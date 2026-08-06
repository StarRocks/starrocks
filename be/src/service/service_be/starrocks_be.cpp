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

#include <unistd.h>

#if defined(LEAK_SANITIZER)
#include <sanitizer/lsan_interface.h>
#endif

#include <algorithm>
#include <cstdint>
#include <utility>

#include "agent/agent_server.h"
#include "agent/heartbeat_server.h"
#include "backend_service.h"
#include "base/brpc/brpc.h"
#include "cache/datacache.h"
#include "cache/disk_cache/block_cache.h"
#include "common/config_cache_fwd.h"
#include "common/config_exec_env_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_network_fwd.h"
#include "common/metrics/process_metrics_registry.h"
#include "common/process_exit.h"
#include "common/status.h"
#include "common/system/backend_options.h"
#include "common/thread/priority_thread_pool.hpp"
#include "common/thread/threadpool.h"
#include "compute_env/compute_env.h"
#include "compute_env/staros/staros_worker_runtime.h"
#include "data_workflows/data_workflows_env.h"
#include "exec/exec_env.h"
#include "exec/pipeline/driver_executor_factory.h"
#include "exec/pipeline/driver_queue_factory.h"
#include "exec_primitive/pipeline/primitives/pipeline_metrics.h"
#include "module/connector_bootstrap.h"
#include "orchestration/orchestration_env.h"
#include "platform/platform_env.h"
#include "platform/store_path.h"
#include "runtime/current_thread.h"
#include "schema_scanner/builtin_schema_scanner_factory.h"
#include "service/daemon.h"
#include "service/service.h"
#include "service/service_be/arrow_flight_sql_service.h"
#include "service/service_be/http_service.h"
#include "service/service_be/internal_service.h"
#include "service/service_be/start_failure.h"
#include "storage/lake/metacache.h"
#include "storage/storage_env.h"
#ifndef __APPLE__
#include "service/service_be/lake_service.h"
#include "storage/lake/tablet_manager.h"
#endif
#include "common/system/mem_info.h"
#include "common/util/thrift_server.h"
#include "storage/storage_engine.h"

#ifdef WITH_STARCACHE
#include "cache/disk_cache/starcache_engine.h"
#endif

namespace brpc {

DECLARE_uint64(max_body_size);
DECLARE_int64(socket_max_unwritten_bytes);
DECLARE_bool(socket_keepalive);
DECLARE_int32(max_connection_pool_size);

} // namespace brpc

namespace bthread {

// Defined by bRPC in timer_thread.cpp.
DECLARE_uint32(brpc_timer_heap_sweep_min_size);
DECLARE_uint32(brpc_timer_max_wakeup_interval_ms);

} // namespace bthread

namespace starrocks {

StorageEngine* init_storage_engine(RuntimeEnv* runtime_env, std::vector<StorePath> paths, bool as_cn,
                                   TableMetricsManager* table_metrics_mgr) {
    DCHECK(runtime_env != nullptr);
    // Init and open storage engine.
    EngineOptions options;
    options.store_paths = std::move(paths);
    options.backend_uid = UniqueId::gen_uid();
    options.compaction_mem_tracker = runtime_env->compaction_mem_tracker();
    options.update_mem_tracker = runtime_env->update_mem_tracker();
    options.table_metrics_mgr = table_metrics_mgr;
    options.need_write_cluster_id = !as_cn;
    StorageEngine* engine = nullptr;

    EXIT_START_IF_ERROR(StorageEngine::open(options, &engine));

    return engine;
}

StorageEnvOptions make_storage_env_options(RuntimeEnv* runtime_env, PlatformEnv* platform_env) {
    DCHECK(runtime_env != nullptr);
    DCHECK(platform_env != nullptr);

    StorageEnvOptions storage_env_options;
    storage_env_options.store_path_registry = platform_env->store_path_registry();
    storage_env_options.update_mem_tracker = runtime_env->update_mem_tracker();
    storage_env_options.process_mem_limit = runtime_env->process_mem_limit();
    storage_env_options.vector_index_mem_tracker = runtime_env->vector_index_mem_tracker();
    storage_env_options.lake_tablet_metadata_cache_limit = lake::metacache_capacity(
            runtime_env->process_mem_limit(), config::lake_tablet_metadata_cache_limit_percent);
    storage_env_options.lake_segment_metadata_cache_limit = lake::metacache_capacity(
            runtime_env->process_mem_limit(), config::lake_segment_metadata_cache_limit_percent);
#if defined(USE_STAROS) && !defined(BE_TEST) && !defined(BUILD_FORMAT_LIB)
    storage_env_options.lake_location_provider_mode = LakeLocationProviderMode::kStarlet;
#elif defined(BE_TEST)
    storage_env_options.lake_location_provider_mode = LakeLocationProviderMode::kFixed;
#endif
    return storage_env_options;
}

ComputeEnvOptions make_compute_env_options(RuntimeEnv* runtime_env, MetricRegistry* metrics,
                                           const std::vector<StorePath>& paths, bool as_cn) {
    DCHECK(runtime_env != nullptr);

    std::vector<std::string> compute_store_paths;
    compute_store_paths.reserve(paths.size());
    for (const auto& path : paths) {
        compute_store_paths.emplace_back(path.path);
    }

    ComputeEnvOptions options;
    options.runtime_env = runtime_env;
    options.metrics = metrics;
    options.store_paths = std::move(compute_store_paths);
    options.as_cn = as_cn;
    options.query_cache_capacity = std::max<size_t>(config::query_cache_capacity, 4L * 1024 * 1024);
    options.driver_queue_factory = pipeline::create_query_shared_driver_queue;
    options.driver_executor_factory = pipeline::create_workgroup_driver_executor;
    return options;
}

void register_pipeline_prepare_pool_metric_hook(RuntimeEnv* runtime_env) {
    pipeline::PipelineExecutorMetrics::instance()->register_pipe_prepare_pool_queue_len_hook([runtime_env] {
        auto pool = runtime_env->pipeline_prepare_pool();
        return pool == nullptr ? 0L : static_cast<int64_t>(pool->get_queue_size());
    });
}

Status init_storage_env(RuntimeEnv* runtime_env, PlatformEnv* platform_env, ComputeEnv* compute_env) {
    DCHECK(compute_env != nullptr);

    RETURN_IF_ERROR_WITH_WARN(StorageEnv::GetInstance()->init(make_storage_env_options(runtime_env, platform_env)),
                              "init StorageEnv failed");
    StorageEnv::GetInstance()->set_spill_dir_mgr(compute_env->spill_dir_mgr());
    StorageEnv::GetInstance()->set_load_spill_block_merge_executor(compute_env->load_spill_block_merge_executor());
    return Status::OK();
}

extern void shutdown_tracer();

void start_be(const std::vector<StorePath>& paths, bool as_cn) {
    std::string process_name = as_cn ? "CN" : "BE";

    if (config::brpc_timer_heap_sweep_min_size <= 0) {
        LOG(FATAL) << "brpc_timer_heap_sweep_min_size must be greater than 0";
    }
    if (config::brpc_timer_max_wakeup_interval_ms < 0) {
        LOG(FATAL) << "brpc_timer_max_wakeup_interval_ms must be greater than or equal to 0";
    }
    // Set these process-wide gflags before Daemon or PlatformEnv can start a TimerThread.
    bthread::FLAGS_brpc_timer_heap_sweep_min_size = static_cast<uint32_t>(config::brpc_timer_heap_sweep_min_size);
    bthread::FLAGS_brpc_timer_max_wakeup_interval_ms = static_cast<uint32_t>(config::brpc_timer_max_wakeup_interval_ms);

    // A failed start step leaves through exit_on_start_failure() (or EXIT_START_IF_ERROR), never exit(): once the
    // caches are up, exit() aborts in a static destructor instead of exiting with the error code.
    int start_step = 1;
#ifdef USE_STAROS
    // Before any cache or thread exists, so that an invalid value is refused before anything starts.
    EXIT_START_IF_ERROR(validate_remote_io_scheduler_config());
#endif
    // Metric singletons keep registry back-pointers, so the process registry must outlive shutdown.
    static auto* process_metrics_registry = new ProcessMetricsRegistry("starrocks_be");

    auto daemon = std::make_unique<Daemon>();
    daemon->init(as_cn, paths, process_metrics_registry);
    LOG(INFO) << process_name << " start step " << start_step++ << ": daemon threads start successfully";

#ifndef __APPLE__
    EXIT_START_IF_ERROR(
            connector::init_builtin_connector_runtime(std::string(getenv("STARROCKS_HOME")) + "/lib/jdbc_drivers"));
    LOG(INFO) << process_name << " start step " << start_step++ << ": connector runtime init successfully";
#endif

    // init network option
    if (!BackendOptions::init(as_cn)) {
        exit_on_start_failure(-1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": backend network options init successfully";

    auto* platform_env = PlatformEnv::GetInstance();
    PlatformEnvOptions platform_env_options;
    platform_env_options.metrics = process_metrics_registry->root_registry();
    platform_env_options.store_paths = paths;
    EXIT_START_IF_ERROR(platform_env->init(std::move(platform_env_options)));
    LOG(INFO) << process_name << " start step " << start_step++ << ": platform env init successfully";

    // init runtime env
    auto* runtime_env = RuntimeEnv::GetInstance();
    EXIT_START_IF_ERROR(runtime_env->init(process_metrics_registry->root_registry()));
    LOG(INFO) << process_name << " start step " << start_step++ << ": runtime env init successfully";

    // cache env should be initialized before init_storage_engine,
    // because apply task is triggered in init_storage_engine and needs cache env.
    auto* cache_env = DataCache::GetInstance();
    cache_env->set_mem_trackers(runtime_env->datacache_mem_tracker(), runtime_env->page_cache_mem_tracker());
#ifndef __APPLE__
    std::vector<std::string> cache_storage_root_paths;
    cache_storage_root_paths.reserve(paths.size());
    for (const auto& path : paths) {
        cache_storage_root_paths.emplace_back(path.path);
    }
    DataCacheInitOptions cache_init_options;
    cache_init_options.storage_root_paths = std::move(cache_storage_root_paths);
    cache_init_options.metrics = process_metrics_registry->root_registry();
    cache_init_options.process_mem_limit = runtime_env->process_mem_limit();
    cache_init_options.process_mem_tracker = runtime_env->process_mem_tracker();
    EXIT_START_IF_ERROR(cache_env->init(cache_init_options));
    LOG(INFO) << process_name << " start step " << start_step++ << ": cache env init successfully";
#else
    // On macOS, skip DataCache initialization
    LOG(INFO) << process_name << " start step " << start_step++ << ": cache env disabled on macOS";
#endif

    auto* storage_engine =
            init_storage_engine(runtime_env, paths, as_cn, process_metrics_registry->table_metrics_mgr());
    LOG(INFO) << process_name << " start step " << start_step++ << ": storage engine init successfully";

    auto* exec_env = ExecEnv::GetInstance();
    EXIT_START_IF_ERROR(connector::bootstrap_builtin_connectors());
    auto* process_metrics = process_metrics_registry->root_registry();
    EXIT_START_IF_ERROR(runtime_env->init_execution_thread_pools(process_metrics));
    register_pipeline_prepare_pool_metric_hook(runtime_env);

    auto compute_env = std::make_unique<ComputeEnv>();
    EXIT_START_IF_ERROR(compute_env->init(make_compute_env_options(runtime_env, process_metrics, paths, as_cn)));
    LOG(INFO) << process_name << " start step " << start_step++ << ": compute env init successfully";

    exec_env->set_compute_env(compute_env.get());
    EXIT_START_IF_ERROR(runtime_env->init_lake_thread_pools(process_metrics));
    EXIT_START_IF_ERROR(exec_env->init(process_metrics_registry, runtime_env, create_builtin_schema_scanner_factory()));
    LOG(INFO) << process_name << " start step " << start_step++ << ": exec env init successfully";

    EXIT_START_IF_ERROR(init_storage_env(runtime_env, platform_env, compute_env.get()));
    LOG(INFO) << process_name << " start step " << start_step++ << ": storage env init successfully";

    auto data_workflows_env = std::make_unique<DataWorkflowsEnv>();
    DataWorkflowsEnvOptions data_workflows_env_options;
    data_workflows_env_options.exec_env = exec_env;
    data_workflows_env_options.lake_tablet_manager = StorageEnv::GetInstance()->lake_tablet_manager();
    data_workflows_env_options.diagnose_daemon = runtime_env->diagnose_daemon();
    data_workflows_env_options.brpc_stub_cache = platform_env->brpc_stub_cache();
    data_workflows_env_options.metrics = process_metrics_registry->root_registry();
    data_workflows_env_options.table_metrics_mgr = process_metrics_registry->table_metrics_mgr();
    data_workflows_env_options.load_mem_tracker = runtime_env->load_mem_tracker();
    data_workflows_env_options.load_stream_mgr = exec_env->load_stream_mgr();
    EXIT_START_IF_ERROR(data_workflows_env->init(data_workflows_env_options));
    LOG(INFO) << process_name << " start step " << start_step++ << ": data workflows env init successfully";

    auto orchestration_env = std::make_unique<orchestration::OrchestrationEnv>();
    EXIT_START_IF_ERROR(orchestration_env->init(exec_env, process_metrics_registry->root_registry(),
                                                data_workflows_env->stream_load_executor()));
    LOG(INFO) << process_name << " start step " << start_step++ << ": orchestration env init successfully";

    auto agent_server = std::make_unique<AgentServer>(exec_env, false);
    // AgentServer::start() starts workers that can read ExecEnv::agent_server()
    // immediately, so publish the pointer before starting those workers.
    exec_env->set_agent_server(agent_server.get());
    auto agent_status = agent_server->start();
    if (!agent_status.ok()) {
        exec_env->set_agent_server(nullptr);
        LOG(ERROR) << agent_status.message();
        exit_on_start_failure(1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": agent server start successfully";

#if !defined(__APPLE__) && defined(WITH_STARCACHE)
    cache_env->attach_peer_cache_stub_cache(platform_env->brpc_stub_cache());
    LOG(INFO) << process_name << " start step " << start_step++ << ": peer cache BRPC stub cache attached successfully";
#endif

    // Start all background threads of storage engine.
    // SHOULD be called after exec env is initialized.
    EXIT_START_IF_ERROR(storage_engine->start_bg_threads());
    LOG(INFO) << process_name << " start step " << start_step++ << ": storage engine start bg threads successfully";

    [[maybe_unused]] bool use_same_datacache_instance = false;
#ifdef USE_STAROS
#ifndef __APPLE__
    auto* local_cache = cache_env->local_disk_cache();
    if (config::datacache_unified_instance_enable && local_cache && local_cache->is_initialized()) {
        auto* starcache = reinterpret_cast<StarCacheEngine*>(local_cache);
        EXIT_START_IF_ERROR(
                init_staros_worker(starcache->starcache_instance(), process_metrics_registry->table_metrics_mgr()));
        use_same_datacache_instance = true;
    } else {
        EXIT_START_IF_ERROR(init_staros_worker(nullptr, process_metrics_registry->table_metrics_mgr()));
    }
#else
    // On macOS, disable staros worker with starcache
    EXIT_START_IF_ERROR(init_staros_worker(nullptr, process_metrics_registry->table_metrics_mgr()));
#endif
    LOG(INFO) << process_name << " start step " << start_step++ << ": staros worker init successfully";
#endif
#ifndef __APPLE__
    // Register datacache metrics
    EXIT_START_IF_ERROR(cache_env->enable_metrics_update_hook(process_metrics_registry->root_registry(),
                                                              use_same_datacache_instance));
#endif

    // Start thrift server
    int thrift_port = config::be_port;
    if (as_cn && config::thrift_port != 0) {
        thrift_port = config::thrift_port;
        LOG(WARNING) << "'thrift_port' is deprecated, please update be.conf to use 'be_port' instead!";
    }
    auto thrift_server = BackendService::create(exec_env, orchestration_env.get(),
                                                process_metrics_registry->root_registry(), thrift_port);

    if (auto status = thrift_server->start(); !status.ok()) {
        LOG(ERROR) << "Fail to start BackendService thrift server on port " << thrift_port << ": " << status;
        exit_on_start_failure(1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": start thrift server successfully";

    // Start brpc server
    brpc::FLAGS_max_body_size = config::brpc_max_body_size;

    // Configure keepalive.
    brpc::FLAGS_socket_keepalive = config::brpc_socket_keepalive;

    brpc::FLAGS_socket_max_unwritten_bytes = config::brpc_socket_max_unwritten_bytes;

    // Client-side flag, only consulted when brpc_connection_type is "pooled". brpc re-reads it on every
    // pooled get/return, so it can also be tuned at runtime through brpc's builtin /flags page.
    brpc::FLAGS_max_connection_pool_size = config::brpc_max_connection_pool_size;

    auto brpc_server = std::make_unique<brpc::Server>();

    auto* load_channel_mgr = data_workflows_env->load_channel_mgr();
    auto* batch_write_mgr = data_workflows_env->batch_write_mgr();
    BackendInternalServiceImpl<PInternalService> internal_service(exec_env, orchestration_env.get(), load_channel_mgr,
                                                                  batch_write_mgr);
#ifndef __APPLE__
    LakeServiceImpl lake_service(exec_env, StorageEnv::GetInstance()->lake_tablet_manager(), load_channel_mgr);

    brpc_server->AddService(&internal_service, brpc::SERVER_DOESNT_OWN_SERVICE);
    brpc_server->AddService(&lake_service, brpc::SERVER_DOESNT_OWN_SERVICE);
#else
    brpc_server->AddService(&internal_service, brpc::SERVER_DOESNT_OWN_SERVICE);
#endif

    brpc::ServerOptions options;
    if (config::brpc_num_threads != -1) {
        options.num_threads = config::brpc_num_threads;
    }
    if (config::enable_https) {
        auto sslOptions = options.mutable_ssl_options();
        sslOptions->default_cert.certificate = config::ssl_certificate_path;
        sslOptions->default_cert.private_key = config::ssl_private_key_path;
    }

#ifndef __APPLE__
    const auto lake_service_max_concurrency = config::lake_service_max_concurrency;
    const auto service_name = "starrocks.LakeService";
    const auto methods = {"abort_txn",
                          "abort_compaction",
                          "compact",
                          "drop_table",
                          "delete_data",
                          "delete_tablet",
                          "get_tablet_stats",
                          "publish_version",
                          "publish_log_version",
                          "publish_log_version_batch",
                          "vacuum",
                          "vacuum_full",
                          "aggregate_publish_version",
                          "aggregate_compact"};
    for (auto method : methods) {
        brpc_server->MaxConcurrencyOf(service_name, method) = lake_service_max_concurrency;
    }
#endif
    int brpc_port = config::brpc_port;
    butil::EndPoint point;
    if (butil::str2endpoint(BackendOptions::get_service_bind_address(), brpc_port, &point) < 0) {
        LOG(ERROR) << "Fail to convert address. Please check your backend config.";
        exit_on_start_failure(1);
    }
    LOG(INFO) << "BRPC server bind to host: " << BackendOptions::get_service_bind_address() << ", port: " << brpc_port;
    if (auto ret = brpc_server->Start(point, &options); ret != 0) {
        LOG(ERROR) << "BRPC service did not start correctly, exiting errcoe: " << ret;
        exit_on_start_failure(1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": start brpc server successfully";

    // Start HTTP server
#ifndef __APPLE__
    auto http_server = std::make_unique<HttpServiceBE>(
            cache_env, exec_env, orchestration_env.get(), *runtime_env, process_metrics_registry, load_channel_mgr,
            data_workflows_env->stream_load_executor(), data_workflows_env->transaction_mgr(), batch_write_mgr,
            config::be_http_port, config::be_http_num_workers);
#else
    // On macOS, pass nullptr for cache_env
    auto http_server = std::make_unique<HttpServiceBE>(
            nullptr, exec_env, orchestration_env.get(), *runtime_env, process_metrics_registry, load_channel_mgr,
            data_workflows_env->stream_load_executor(), data_workflows_env->transaction_mgr(), batch_write_mgr,
            config::be_http_port, config::be_http_num_workers);
#endif
    if (auto status = http_server->start(); !status.ok()) {
        LOG(ERROR) << process_name << " http server did not start correctly, exiting: " << status.message();
        exit_on_start_failure(1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": start http server successfully";

    // Start Arrow Flight SQL server
#ifndef __APPLE__
    auto arrow_flight_sql_server = std::make_unique<ArrowFlightSqlServer>();
    if (auto status = arrow_flight_sql_server->start(config::arrow_flight_port); !status.ok()) {
        LOG(ERROR) << process_name << " Arrow Flight Sql Server did not start correctly, exiting: " << status.message()
                   << ". Its port might be occupied. You can modify `arrow_flight_port` in `be.conf` to an unused port "
                      "or set it to -1 to disable it.";
        exit_on_start_failure(1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": start arrow flight sql server successfully";
#endif

    // Start heartbeat server
    std::unique_ptr<ThriftServer> heartbeat_server;
    if (auto ret = create_heartbeat_server(process_metrics_registry->root_registry(), config::heartbeat_service_port,
                                           config::heartbeat_service_thread_count);
        !ret.ok()) {
        LOG(ERROR) << process_name << " heartbeat server did not start correctly, exiting: " << ret.status().message();
        exit_on_start_failure(1);
    } else {
        heartbeat_server = std::move(ret.value());
    }
    if (auto status = heartbeat_server->start(); !status.ok()) {
        LOG(ERROR) << process_name << " heartbeat server dint not start correctlr, exiting: " << status.message();
        exit_on_start_failure(1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": start heartbeat server successfully";

    LOG(INFO) << process_name << " started successfully";

    while (!process_exit_in_progress()) {
        sleep(1);
    }

    int exit_step = 1;

    orchestration_env->wait_for_finish();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": wait exec engine tasks finish successfully";

    heartbeat_server->stop();
    heartbeat_server->join();
    heartbeat_server.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": heartbeat server exit successfully";

#ifndef __APPLE__
    arrow_flight_sql_server->stop();
    arrow_flight_sql_server.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": Arrow Flight SQL server exit successfully";
#endif

    http_server->stop();
    brpc_server->Stop(0);
    thrift_server->stop();

    daemon->stop();
    daemon.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": daemon threads exit successfully";

    // Keep AgentServer stop before StorageEngine stop: AgentServer pools may submit
    // storage cleanup work, and StorageEngine::stop() drains the cleanup executor.
    agent_server->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": agent server stop successfully";

    orchestration_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": orchestration env stop successfully";

    data_workflows_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": data workflows env stop successfully";

    StorageEnv::GetInstance()->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": storage env stop successfully";

    exec_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": exec env stop successfully";

    compute_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": compute env stop successfully";

    // Executors and pollers can no longer submit closes. Join running closes and cancel queued ones before
    // freeing the operators, sinks and RuntimeStates they reference. Their object-store dependencies and
    // put_combined_txn_log pool must remain alive until this completes.
    if (auto* close_pool = runtime_env->load_sink_close_thread_pool(); close_pool != nullptr) {
        close_pool->shutdown();
    }
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": load sink close thread pool shutdown successfully";

    exec_env->clear_query_contexts();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": query contexts clear successfully";

    runtime_env->shutdown_thread_pools();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": runtime env thread pools shutdown successfully";

    storage_engine->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": storage engine exit successfully";

#ifdef USE_STAROS
    StorageEnv::GetInstance()->stop_lake_tablet_manager();
    shutdown_staros_worker();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": staros worker exit successfully";
#endif

    http_server->join();
    http_server.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": http server exit successfully";

    brpc_server->Join();
    brpc_server.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": brpc server exit successfully";

    thrift_server->join();
    thrift_server.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": thrift server exit successfully";

    exec_env->set_agent_server(nullptr);
    agent_server.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": agent server destroy successfully";

    orchestration_env->destroy();
    orchestration_env.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": orchestration env destroy successfully";

    // Batch-write fragment attachments capture the DataWorkflows-owned manager.
    // Keep DataWorkflows alive until request servers have joined, query contexts
    // have released their attachments, and Orchestration has been destroyed.
    data_workflows_env->destroy();
    data_workflows_env.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": data workflows env destroy successfully";

    StorageEnv::GetInstance()->set_spill_dir_mgr(nullptr);
    StorageEnv::GetInstance()->set_load_spill_block_merge_executor(nullptr);
    StorageEnv::GetInstance()->destroy();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": storage env destroy successfully";

    exec_env->destroy();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": exec env destroy successfully";

    compute_env->destroy();
    compute_env.reset();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": compute env destroy successfully";

    delete storage_engine;

    // Tear down the StorageEnv-owned VectorIndexCache before runtime_env->stop()
    // destroys the MemTracker hierarchy the entry deleters consume against.
    StorageEnv::GetInstance()->destroy_vector_index_cache();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": vector index cache destroy successfully";

#ifndef __APPLE__
    cache_env->destroy();
    LOG(ERROR) << process_name << " exit step " << exit_step++ << ": cache env destroy successfully";
#else
    LOG(ERROR) << process_name << " exit step " << exit_step++ << ": cache env disabled on macOS";
#endif

    // Unbind with MemTracker
    tls_mem_tracker = nullptr;

    runtime_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": runtime env stop successfully";

    platform_env->destroy();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": platform env destroy successfully";

    shutdown_tracer();

    LOG(INFO) << process_name << " exited successfully";
}

} // namespace starrocks
