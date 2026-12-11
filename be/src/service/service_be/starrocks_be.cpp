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

#include <gperftools/malloc_extension.h>
#include <unistd.h>

#if defined(LEAK_SANITIZER)
#include <sanitizer/lsan_interface.h>
#endif

#include "agent/heartbeat_server.h"
#include "backend_service.h"
#include "cache/datacache.h"
#include "cache/disk_cache/block_cache.h"
<<<<<<< HEAD
#include "common/config.h"
#include "common/daemon.h"
=======
#include "common/config_cache_fwd.h"
#include "common/config_exec_env_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_network_fwd.h"
#include "common/metrics/process_metrics_registry.h"
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
#include "common/process_exit.h"
#include "common/status.h"
#include "fs/s3/poco_common.h"
#include "runtime/current_thread.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/global_variables.h"
#include "runtime/jdbc_driver_manager.h"
#include "service/backend_options.h"
#include "service/brpc.h"
#include "service/service.h"
#include "service/service_be/arrow_flight_sql_service.h"
#include "service/service_be/http_service.h"
#include "service/service_be/internal_service.h"
<<<<<<< HEAD
=======
#include "service/service_be/start_failure.h"
#include "storage/lake/metacache.h"
#include "storage/storage_env.h"
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
#ifndef __APPLE__
#include "service/service_be/lake_service.h"
#include "storage/lake/tablet_manager.h"
#endif
#include "cache/datacache_metrics.h"
#include "service/staros_worker.h"
#include "storage/storage_engine.h"
#include "util/logging.h"
#include "util/mem_info.h"
#include "util/thrift_rpc_helper.h"
#include "util/thrift_server.h"

#ifdef WITH_STARCACHE
#include "cache/disk_cache/starcache_engine.h"
#endif

namespace brpc {

DECLARE_uint64(max_body_size);
DECLARE_int64(socket_max_unwritten_bytes);
DECLARE_bool(socket_keepalive);

} // namespace brpc

namespace starrocks {

StorageEngine* init_storage_engine(GlobalEnv* global_env, std::vector<StorePath> paths, bool as_cn) {
    // Init and open storage engine.
    EngineOptions options;
    options.store_paths = std::move(paths);
    options.backend_uid = UniqueId::gen_uid();
    options.compaction_mem_tracker = global_env->compaction_mem_tracker();
    options.update_mem_tracker = global_env->update_mem_tracker();
    options.need_write_cluster_id = !as_cn;
    StorageEngine* engine = nullptr;

    EXIT_START_IF_ERROR(StorageEngine::open(options, &engine));

    return engine;
}

extern void shutdown_tracer();

void start_be(const std::vector<StorePath>& paths, bool as_cn) {
    std::string process_name = as_cn ? "CN" : "BE";

    // A failed start step leaves through exit_on_start_failure() (or EXIT_START_IF_ERROR), never exit(): once the
    // caches are up, exit() aborts in a static destructor instead of exiting with the error code.
    int start_step = 1;
<<<<<<< HEAD
=======
#ifdef USE_STAROS
    // Before any cache or thread exists, so that an invalid value is refused before anything starts.
    EXIT_START_IF_ERROR(validate_remote_io_scheduler_config());
#endif
    // Metric singletons keep registry back-pointers, so the process registry must outlive shutdown.
    static auto* process_metrics_registry = new ProcessMetricsRegistry("starrocks_be");
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))

    auto daemon = std::make_unique<Daemon>();
    daemon->init(as_cn, paths);
    LOG(INFO) << process_name << " start step " << start_step++ << ": daemon threads start successfully";

#ifndef __APPLE__
<<<<<<< HEAD
    // init jdbc driver manager
    EXIT_IF_ERROR(JDBCDriverManager::getInstance()->init(std::string(getenv("STARROCKS_HOME")) + "/lib/jdbc_drivers"));
    LOG(INFO) << process_name << " start step " << start_step++ << ": jdbc driver manager init successfully";
=======
    EXIT_START_IF_ERROR(
            connector::init_builtin_connector_runtime(std::string(getenv("STARROCKS_HOME")) + "/lib/jdbc_drivers"));
    LOG(INFO) << process_name << " start step " << start_step++ << ": connector runtime init successfully";
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
#endif

    // init network option
    if (!BackendOptions::init(as_cn)) {
        exit_on_start_failure(-1);
    }
    LOG(INFO) << process_name << " start step " << start_step++ << ": backend network options init successfully";

<<<<<<< HEAD
    // init global env
    auto* global_env = GlobalEnv::GetInstance();
    EXIT_IF_ERROR(global_env->init());
    LOG(INFO) << process_name << " start step " << start_step++ << ": global env init successfully";

    // make sure global variables are initialized
    auto* global_vars = GlobalVariables::GetInstance();
    CHECK(global_vars->is_init()) << "global variables not initialized";
    LOG(INFO) << process_name << " start step " << start_step++ << ": global variables init successfully";
=======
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
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))

    // cache env should be initialized before init_storage_engine,
    // because apply task is triggered in init_storage_engine and needs cache env.
#ifndef __APPLE__
<<<<<<< HEAD
    auto* cache_env = DataCache::GetInstance();
    EXIT_IF_ERROR(cache_env->init(paths));
=======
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
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
    LOG(INFO) << process_name << " start step " << start_step++ << ": cache env init successfully";
#else
    // On macOS, skip DataCache initialization
    LOG(INFO) << process_name << " start step " << start_step++ << ": cache env disabled on macOS";
#endif

    auto* storage_engine = init_storage_engine(global_env, paths, as_cn);
    LOG(INFO) << process_name << " start step " << start_step++ << ": storage engine init successfully";

    auto* exec_env = ExecEnv::GetInstance();
<<<<<<< HEAD
    EXIT_IF_ERROR(exec_env->init(paths, as_cn));
    LOG(INFO) << process_name << " start step " << start_step++ << ": exec env init successfully";

=======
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

>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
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
<<<<<<< HEAD
        init_staros_worker(starcache->starcache_instance());
        use_same_datacache_instance = true;
    } else {
        init_staros_worker(nullptr);
    }
#else
    // On macOS, disable staros worker with starcache
    init_staros_worker(nullptr);
=======
        EXIT_START_IF_ERROR(
                init_staros_worker(starcache->starcache_instance(), process_metrics_registry->table_metrics_mgr()));
        use_same_datacache_instance = true;
    } else {
        EXIT_START_IF_ERROR(init_staros_worker(nullptr, process_metrics_registry->table_metrics_mgr()));
    }
#else
    // On macOS, disable staros worker with starcache
    EXIT_START_IF_ERROR(init_staros_worker(nullptr, process_metrics_registry->table_metrics_mgr()));
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
#endif
    LOG(INFO) << process_name << " start step " << start_step++ << ": staros worker init successfully";
#endif
#ifndef __APPLE__
    // Register datacache metrics
<<<<<<< HEAD
    register_datacache_metrics(use_same_datacache_instance);
=======
    EXIT_START_IF_ERROR(cache_env->enable_metrics_update_hook(process_metrics_registry->root_registry(),
                                                              use_same_datacache_instance));
>>>>>>> 447849c ([BugFix] Exit a failed BE start without running static destructors (#86650))
#endif

    // set up thrift client before providing any service to the external
    // because these services may use thrift client, for example, stream
    // load will send thrift rpc to FE after http server is started
    ThriftRpcHelper::setup(exec_env);

    // Start thrift server
    int thrift_port = config::be_port;
    if (as_cn && config::thrift_port != 0) {
        thrift_port = config::thrift_port;
        LOG(WARNING) << "'thrift_port' is deprecated, please update be.conf to use 'be_port' instead!";
    }
    auto thrift_server = BackendService::create<BackendService>(exec_env, thrift_port);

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
    auto brpc_server = std::make_unique<brpc::Server>();

    BackendInternalServiceImpl<PInternalService> internal_service(exec_env);
#ifndef __APPLE__
    LakeServiceImpl lake_service(exec_env, exec_env->lake_tablet_manager());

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
    auto http_server =
            std::make_unique<HttpServiceBE>(cache_env, exec_env, config::be_http_port, config::be_http_num_workers);
#else
    // On macOS, pass nullptr for cache_env
    auto http_server =
            std::make_unique<HttpServiceBE>(nullptr, exec_env, config::be_http_port, config::be_http_num_workers);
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
    if (auto ret = create_heartbeat_server(exec_env, config::heartbeat_service_port,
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

    exec_env->wait_for_finish();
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

    exec_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": exec engine destroy successfully";

    storage_engine->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": storage engine exit successfully";

#ifdef USE_STAROS
    if (exec_env->lake_tablet_manager() != nullptr) {
        exec_env->lake_tablet_manager()->stop();
    }
    shutdown_staros_worker();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": staros worker exit successfully";
#endif

#ifndef __APPLE__
    if (config::enable_poco_client_for_aws_sdk) {
        starrocks::poco::HTTPSessionPools::instance().shutdown();
        LOG(INFO) << process_name << " exit step " << exit_step++ << ": poco connection pool shutdown successfully";
    }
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

    exec_env->destroy();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": exec env destroy successfully";

    delete storage_engine;

#ifndef __APPLE__
    cache_env->destroy();
    LOG(ERROR) << process_name << " exit step " << exit_step++ << ": cache env destroy successfully";
#else
    LOG(ERROR) << process_name << " exit step " << exit_step++ << ": cache env disabled on macOS";
#endif

    // Unbind with MemTracker
    tls_mem_tracker = nullptr;

    global_env->stop();
    LOG(INFO) << process_name << " exit step " << exit_step++ << ": global env stop successfully";

    shutdown_tracer();

    LOG(INFO) << process_name << " exited successfully";
}
} // namespace starrocks
