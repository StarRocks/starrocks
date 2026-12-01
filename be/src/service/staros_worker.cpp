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

#ifdef USE_STAROS
#include "service/staros_worker.h"

#include <fslib/fslib_all_initializer.h>
#include <starlet.h>
#include <worker.h>

#include <algorithm>
#include <limits>

#include "common/config.h"
#include "common/gflags_utils.h"
#include "common/logging.h"
#include "common/shutdown_hook.h"
#include "file_store.pb.h"
#include "fmt/format.h"
#include "fslib/star_cache_configuration.h"
#include "fslib/star_cache_handler.h"
#include "gflags/gflags.h"
#include "gutil/strings/numbers.h"
#include "util/await.h"
#include "util/debug_util.h"
#include "util/defer_op.h"
#include "util/lru_cache.h"
#include "util/sha.h"
#include "util/starrocks_metrics.h"

// cachemgr thread pool size
DECLARE_int32(cachemgr_threadpool_size);
// buffer size in starlet fs buffer stream, size <= 0 means not use buffer stream.
DECLARE_int32(fs_stream_buffer_size_bytes);
// domain allow list to force starlet using s3 virtual address style
DECLARE_string(fslib_s3_virtual_address_domainlist);
// s3client factory cache capacity
DECLARE_int32(fslib_s3client_max_items);
// s3client max connections
DECLARE_int32(fslib_s3client_max_connections);
// s3client max instances per cache item, allow using multiple client instances per cache
DECLARE_int32(fslib_s3client_max_instance_per_item);
DECLARE_int32(fslib_s3client_nonread_max_retries);
DECLARE_int32(fslib_s3client_nonread_retry_scale_factor);
DECLARE_int32(fslib_s3client_connect_timeout_ms);
DECLARE_int32(fslib_s3client_request_timeout_ms);
DECLARE_bool(fslib_s3client_use_list_objects_v1);
// Object-store upload thresholds; see the starlet_fslib_* BE configs of the same names.
DECLARE_int64(fslib_s3_max_single_part_size);
DECLARE_int64(fslib_s3_min_upload_part_size);
DECLARE_int64(fslib_gs_max_single_part_size);
DECLARE_int64(fslib_azure_storage_max_single_part_size);
DECLARE_int64(fslib_azure_storage_min_upload_part_size);
// threadpool size for buffer prefetch task
DECLARE_int32(fs_buffer_prefetch_threadpool_size);
// switch to turn on/off buffer prefetch when read
DECLARE_bool(fs_enable_buffer_prefetch);

namespace starrocks {

namespace {

// starlet's validator only runs through SetCommandLineOption, so apply it explicitly here.
// Calling starlet's own predicate avoids duplicating its rule, while the typed FLAGS_ assignment
// keeps compile-time name checking and keeps the defining archive member linked.
void apply_positive_int64_starlet_flag(const char* be_config, const char* flag_name, int64_t& flag, int64_t value) {
    if (!staros::starlet::common::validate_positive_int64(flag_name, value)) {
        LOG(WARNING) << "invalid value for BE config " << be_config << " (starlet flag " << flag_name << "): " << value
                     << "; not applied, effective value remains " << flag;
        return;
    }
    flag = value;
}

// Both globals are read by any thread that touches a starlet-backed filesystem and are released by
// `shutdown_staros_worker()` while such threads may still be running, so every access goes through
// `std::atomic_load`/`std::atomic_store`/`std::atomic_exchange`. A plain read racing with the reset
// is undefined behaviour on its own; going through the atomic accessors makes the reader observe
// either a strong reference that keeps the object alive for the whole operation, or a null pointer
// it must handle. `g_starlet` is a `shared_ptr` rather than a `unique_ptr` for exactly that reason:
// a raw pointer would dangle across the blocking starmgr RPCs its callers make.
std::shared_ptr<StarOSWorker> g_worker;
std::shared_ptr<staros::starlet::Starlet> g_starlet;

} // namespace

std::shared_ptr<StarOSWorker> get_staros_worker() {
    // May return nullptr once `shutdown_staros_worker()` has run. Callers must check it: an
    // in-flight load can still reach a starlet filesystem after worker teardown, and dereferencing
    // the null worker there crashes the process instead of failing the load.
    return std::atomic_load(&g_worker);
}

std::shared_ptr<staros::starlet::Starlet> get_starlet() {
    // May return nullptr once `shutdown_staros_worker()` has run. The returned strong reference
    // keeps the runtime alive for the whole operation, so callers must hold it rather than cache a
    // raw pointer across a call.
    return std::atomic_load(&g_starlet);
}

namespace fslib = staros::starlet::fslib;

std::optional<int32_t> starlet_request_timeout_ms(int64_t configured_timeout_ms, bool use_poco_client) {
    if (configured_timeout_ms > std::numeric_limits<int32_t>::max()) {
        return std::nullopt;
    }
    if (configured_timeout_ms < 0) {
        // Curl uses zero as its SDK default. Poco needs a negative sentinel to distinguish the
        // unset value from an explicit zero, which disables its send and receive timeouts.
        return use_poco_client ? -1 : 0;
    }
    return static_cast<int32_t>(configured_timeout_ms);
}

void apply_starlet_upload_threshold_configs() {
#define APPLY_STARLET_UPLOAD_THRESHOLD(BE_CONFIG, STARLET_FLAG) \
    apply_positive_int64_starlet_flag(#BE_CONFIG, #STARLET_FLAG, FLAGS_##STARLET_FLAG, config::BE_CONFIG)

    APPLY_STARLET_UPLOAD_THRESHOLD(starlet_fslib_s3_max_single_part_size, fslib_s3_max_single_part_size);
    APPLY_STARLET_UPLOAD_THRESHOLD(starlet_fslib_s3_min_upload_part_size, fslib_s3_min_upload_part_size);
    APPLY_STARLET_UPLOAD_THRESHOLD(starlet_fslib_gcs_max_single_part_size, fslib_gs_max_single_part_size);
    APPLY_STARLET_UPLOAD_THRESHOLD(starlet_fslib_azure_storage_max_single_part_size,
                                   fslib_azure_storage_max_single_part_size);
    APPLY_STARLET_UPLOAD_THRESHOLD(starlet_fslib_azure_storage_min_upload_part_size,
                                   fslib_azure_storage_min_upload_part_size);
#undef APPLY_STARLET_UPLOAD_THRESHOLD
}

// Every key of `_fs_cache` is a SHA-256 hex digest, see `get_cache_key`.
static constexpr size_t kFsCacheKeySize = 2 * SHA256_DIGEST_LENGTH;

// The capacity of `_fs_cache` that holds |filesystems| filesystems. The cache charges an entry its handle and key
// on top of the 1 it is inserted with, and every key has the same size, so every filesystem is charged the same.
static size_t fs_cache_capacity(int32_t filesystems) {
    static const size_t kEntryCharge = 1 + LRUCache::key_handle_size(CacheKey(std::string(kFsCacheKeySize, '0')));
    return static_cast<size_t>(std::max(filesystems, 0)) * kEntryCharge;
}

StarOSWorker::StarOSWorker(TableMetricsManager* table_metrics_mgr)
        : _cache_mtx(),
          _fs_cache(new_lru_cache(fs_cache_capacity(config::starlet_filesystem_instance_cache_capacity))),
          _table_metrics_mgr(table_metrics_mgr) {}

StarOSWorker::~StarOSWorker() = default;

void StarOSWorker::set_fs_cache_capacity(int32_t capacity) {
    _fs_cache->set_capacity(fs_cache_capacity(capacity));
}

std::optional<uint64_t> StarOSWorker::get_table_id(const ShardInfo& shard) {
    const auto iter = shard.properties.find("tableId");
    if (iter == shard.properties.end()) {
        return std::nullopt;
    }

    uint64_t table_id = 0;
    if (iter->second.find('\0') != std::string::npos || !safe_strtou64(iter->second, &table_id)) {
        LOG(WARNING) << "failed to parse tableId: " << iter->second;
        return std::nullopt;
    }
    return table_id;
}

void StarOSWorker::update_shard_count(int64_t delta) {
    std::lock_guard l(_shard_count_mtx);
    const int64_t count = _shard_count.fetch_add(delta, std::memory_order_relaxed) + delta;
    StarRocksMetrics::instance()->staros_shard_count.set_value(count);
}

absl::Status StarOSWorker::add_shard(const ShardInfo& shard) {
    // Copied before taking the lock, so the lock only covers the map update.
    ShardInfoDetails details(shard);
    absl::Status st;
    std::optional<int64_t> newer_kept_version;
    const bool inserted = _shards.lazy_emplace_l(
            shard.id,
            [&](ShardInfoDetails& existing) {
                const auto& old_info = existing.shard_info;
                if (old_info.path_info.has_fs_info() && shard.path_info.has_fs_info()) {
                    const int64_t kept_version = old_info.path_info.fs_info().version();
                    const int64_t version = shard.path_info.fs_info().version();
                    // The storage version of a shard only goes up, but a delivery built before a storage update can
                    // arrive after the one built after it. Keep the newer storage.
                    if (version < kept_version) {
                        newer_kept_version = kept_version;
                        return;
                    }
                    if (kept_version < version) {
                        st = invalidate_fs(old_info);
                        if (!st.ok()) {
                            return;
                        }
                    }
                }
                existing = std::move(details);
            },
            [&](const auto& construct) {
                construct(shard.id, std::move(details));
                update_shard_count(1);
            });
    if (!st.ok()) {
        return st;
    }
<<<<<<< HEAD:be/src/service/staros_worker.cpp
=======
    if (newer_kept_version.has_value()) {
        LOG_EVERY_N(INFO, 100) << "Ignore shard info of shard " << shard.id << " with storage version "
                               << shard.path_info.fs_info().version() << ", older than the kept version "
                               << *newer_kept_version;
        // Nothing changed here; the listener is notified as for any delivery.
        on_add_shard_event(shard.id);
        return absl::OkStatus();
    }
    {
        // The owner's copy supersedes any borrowed one.
        std::lock_guard bl(_borrowed_mtx);
        _borrowed_cache->erase(CacheKey(borrowed_cache_key(shard.id)));
    }
>>>>>>> 3d6d9b8 ([BugFix] Keep the newer shard info and its own filesystem on racing deliveries (#85094)):be/src/compute_env/staros/staros_worker.cpp
    if (inserted) {
        auto* table_metrics_mgr = _table_metrics_mgr;
#ifndef BE_TEST
        if (table_metrics_mgr == nullptr) {
            table_metrics_mgr = StarRocksMetrics::instance()->table_metrics_mgr();
        }
#endif
        if (table_metrics_mgr != nullptr) {
            if (auto table_id = get_table_id(shard); table_id.has_value()) {
                table_metrics_mgr->register_table(*table_id);
            }
        }
        // it is an insert op to the map
        // NOTE:
        //  1. Since the following statement is invoked outside the lock, it is possible that
        //     the shard may be removed when retrieving from the callback.
        //  2. Expect the callback is as quick and simple as possible, otherwise it will occupy
        //     the GRPC thread too long and blocking response sent back to StarManager. A better
        //     choice would be: starting a new thread pool and send callback tasks in the thread pool.
        on_add_shard_event(shard.id);
    }
    return absl::OkStatus();
}

absl::Status StarOSWorker::invalidate_fs(const ShardInfo& info) {
    auto scheme = build_scheme_from_shard_info(info);
    if (!scheme.ok()) {
        return scheme.status();
    }
    auto conf = build_conf_from_shard_info(info);
    if (!conf.ok()) {
        return conf.status();
    }
    erase_fs_cache(get_cache_key(*scheme, *conf));
    return absl::OkStatus();
}

absl::Status StarOSWorker::remove_shard(const ShardId id) {
    auto* table_metrics_mgr = _table_metrics_mgr;
#ifndef BE_TEST
    if (table_metrics_mgr == nullptr) {
        table_metrics_mgr = StarRocksMetrics::instance()->table_metrics_mgr();
    }
#endif
    std::optional<uint64_t> table_id;
    // The table id is read under the same lock as the erase, so it is the removed entry's.
    if (!_shards.erase_if_locked(id, [&](const ShardInfoDetails& details) {
            if (table_metrics_mgr != nullptr) {
                table_id = get_table_id(details.shard_info);
            }
            return true;
        })) {
        return absl::OkStatus();
    }
    update_shard_count(-1);
    if (table_id.has_value()) {
        table_metrics_mgr->unregister_table(*table_id);
    }
    return absl::OkStatus();
}

absl::StatusOr<staros::starlet::ShardInfo> StarOSWorker::get_shard_info(ShardId id) const {
    ShardInfo info;
    if (!_shards.if_contains(id, [&](const ShardInfoDetails& details) { info = details.shard_info; })) {
        return absl::NotFoundError(fmt::format("failed to get shardinfo {}", id));
    }
    return info;
}

absl::StatusOr<staros::starlet::ShardInfo> StarOSWorker::retrieve_shard_info(ShardId id) {
    auto st = get_shard_info(id);
    if (absl::IsNotFound(st.status())) {
        return _fetch_shard_info_from_remote(id);
    }
    return st;
}

std::vector<staros::starlet::ShardInfo> StarOSWorker::shards() const {
    std::vector<staros::starlet::ShardInfo> vec;
    vec.reserve(_shard_count.load(std::memory_order_relaxed));
    _shards.for_each([&](const auto& shard) { vec.emplace_back(shard.second.shard_info); });
    return vec;
}

std::vector<staros::starlet::ShardId> StarOSWorker::shard_ids() const {
    std::vector<staros::starlet::ShardId> vec;
    vec.reserve(_shard_count.load(std::memory_order_relaxed));
    _shards.for_each([&](const auto& shard) { vec.emplace_back(shard.first); });
    return vec;
}

absl::StatusOr<staros::starlet::WorkerInfo> StarOSWorker::worker_info() const {
    staros::starlet::WorkerInfo worker_info;

    worker_info.worker_id = worker_id();
    worker_info.service_id = service_id();
    worker_info.properties["port"] = std::to_string(config::starlet_port);
    worker_info.properties["be_port"] = std::to_string(config::be_port);
    worker_info.properties["be_http_port"] = std::to_string(config::be_http_port);
    worker_info.properties["be_brpc_port"] = std::to_string(config::brpc_port);
    worker_info.properties["be_heartbeat_port"] = std::to_string(config::heartbeat_service_port);
    worker_info.properties["be_version"] = get_short_version();
    // Inserted in the submaps' hashed order, building the set took 11.7 s at 10M shards (2 s with the old
    // map). Sorted first, it is built in linear time (1 s including the sort).
    auto ids = shard_ids();
    std::sort(ids.begin(), ids.end());
    worker_info.shards.insert(ids.begin(), ids.end());
    return worker_info;
}

absl::Status StarOSWorker::update_worker_info(const staros::starlet::WorkerInfo& new_worker_info) {
    return absl::OkStatus();
}

absl::StatusOr<std::shared_ptr<fslib::FileSystem>> StarOSWorker::get_shard_filesystem(ShardId id,
                                                                                      const Configuration& conf) {
    std::shared_ptr<fslib::FileSystem> fs;
    // shared lock, check if the filesystem already created
    const bool owned = _shards.if_contains(
            id, [&](const ShardInfoDetails& details) { fs = lookup_fs_cache(details.fs_cache_key); });
    if (!owned) {
        // try best to build the filesystem with remote rpc call
        return build_filesystem_on_demand(id, conf);
    }
    if (fs != nullptr) {
        return fs;
    }

    ShardInfo shard_info;
    // unique lock, the key is changed only under it
    const bool still_owned = _shards.modify_if(id, [&](ShardInfoDetails& details) {
        // could be possibly created by another caller since the lookup above
        fs = lookup_fs_cache(details.fs_cache_key);
        if (fs != nullptr) {
            return;
        }
        // Cache miss: reset the fs_cache_key to ensure a new shared_ptr will be created.
        // Reset under the lock: releasing the last holder erases the cache entry by its key string
        // (`erase_fs_cache`), so the erase is done before another caller on this shard installs a new key.
        // Shards in other submaps on the same storage share the key string and are not ordered by it.
        details.fs_cache_key.reset();
        shard_info = details.shard_info;
    });
    if (!still_owned) {
        // removed since the lookup above, try best to build the filesystem with remote rpc call
        return build_filesystem_on_demand(id, conf);
    }
    if (fs != nullptr) {
        return fs;
    }

    // Build the filesystem under no lock, so the op won't hold the lock for a long time.
    // It is possible that multiple filesystems are built for the same shard from multiple threads under no lock here.
    auto fs_or = build_filesystem_from_shard_info(shard_info, conf);
    if (!fs_or.ok()) {
        return fs_or.status();
    }
    TEST_SYNC_POINT("StarOSWorker::get_shard_filesystem:built");
    // could be possibly shards removed or fs get created during unlock-lock
    bool storage_changed = false;
    const bool installed = _shards.modify_if(id, [&](ShardInfoDetails& details) {
        fs = lookup_fs_cache(details.fs_cache_key);
        if (fs != nullptr) {
            return;
        }
<<<<<<< HEAD:be/src/service/staros_worker.cpp
        // Replaced under the lock, like the reset above.
        details.fs_cache_key = std::move(fs_or->first);
=======
        // Attach it only if the shard info still has the storage it was built for. `add_shard` may have replaced the
        // shard info meanwhile, and a filesystem of the old storage would then be served to every later lookup under
        // a hash code starmgr finds correct, so nothing would repair it.
        if (!same_storage(details.shard_info, shard_info)) {
            storage_changed = true;
            return;
        }
        // A replaced key goes out with `fs_or`, after the lock.
        std::swap(details.fs_cache_key, fs_or->first);
>>>>>>> 3d6d9b8 ([BugFix] Keep the newer shard info and its own filesystem on racing deliveries (#85094)):be/src/compute_env/staros/staros_worker.cpp
    });
    if (installed && fs != nullptr) {
        return fs;
    }
    if (storage_changed) {
        // Build one for the current storage instead, with the lock released. Let go of the rejected one's cache key
        // first: unless something else holds it, its cache entry goes with it.
        fs_or->first.reset();
        LOG(INFO) << "Storage of shard " << id << " changed while its filesystem was built, rebuild it";
        return get_shard_filesystem(id, conf);
    }
    return fs_or->second;
}

absl::StatusOr<staros::starlet::ShardInfo> StarOSWorker::_fetch_shard_info_from_remote(ShardId id) {
    static const int64_t kGetShardInfoTimeout = 5 * 1000 * 1000; // 5s (heartbeat interval)
    static const int64_t kCheckInterval = 10 * 1000;             // 10ms
    Awaitility wait;
    // A null starlet means the runtime was already released by `shutdown_staros_worker()`. Treat
    // that as "stop waiting" so a late call fails immediately instead of burning the full timeout.
    auto cond = []() {
        auto starlet = get_starlet();
        return starlet == nullptr || starlet->is_ready();
    };
    auto ret = wait.timeout(kGetShardInfoTimeout).interval(kCheckInterval).until(cond);
    if (!ret) {
        return absl::UnavailableError("starlet is still not ready!");
    }
    // Hold the runtime for the rest of the call: shutdown can release the global at any point, and
    // `get_shard_info()` below blocks on a starmgr RPC that outlives any point-in-time check.
    auto starlet = get_starlet();
    if (starlet == nullptr) {
        return absl::UnavailableError("starlet is not available");
    }

    // get_shard_info call will probably trigger an add_shard() call to worker itself. Be sure there is no dead lock.
    // Count every actual starmgr RPC issued from this fallback path. A high rate signals that
    // FE-side task/node selection is scheduling work on a BE whose local cache does not have
    // the shard (the FE did not push it in time, or the placement was wrong).
    StarRocksMetrics::instance()->staros_shard_info_fallback_total.increment(1);
    auto info_or = starlet->get_shard_info(id);
    if (!info_or.ok()) {
        StarRocksMetrics::instance()->staros_shard_info_fallback_failed_total.increment(1);
    }
    return info_or;
}

absl::StatusOr<std::shared_ptr<fslib::FileSystem>> StarOSWorker::build_filesystem_on_demand(ShardId id,
                                                                                            const Configuration& conf) {
    auto info_or = _fetch_shard_info_from_remote(id);
    if (!info_or.ok()) {
        return info_or.status();
    }
    auto fs_or = build_filesystem_from_shard_info(info_or.value(), conf);
    if (!fs_or.ok()) {
        return fs_or.status();
    }

    // Do not return the cache key shared_ptr, so if it not held by anyone else, the fs instance will be removed from the fs cache immediately.
    return fs_or->second;
}

absl::StatusOr<std::pair<std::shared_ptr<std::string>, std::shared_ptr<fslib::FileSystem>>>
StarOSWorker::build_filesystem_from_shard_info(const ShardInfo& info, const Configuration& conf) {
    // Pass the external configuration to build_conf_from_shard_info as initial configuration.
    // The shard info configuration will be merged on top of it in fslib_conf_from_this().
    auto localconf = build_conf_from_shard_info(info, conf.empty() ? nullptr : &conf);
    if (!localconf.ok()) {
        return localconf.status();
    }
    auto scheme = build_scheme_from_shard_info(info);
    if (!scheme.ok()) {
        return scheme.status();
    }

    return new_shared_filesystem(*scheme, *localconf);
}

bool StarOSWorker::need_enable_cache(const ShardInfo& info) {
    auto cache_info = info.cache_info;
    return cache_info.enable_cache() && !config::starlet_cache_dir.empty();
}

absl::StatusOr<std::string> StarOSWorker::build_scheme_from_shard_info(const ShardInfo& info) {
    if (need_enable_cache(info)) {
        return "cachefs://";
    }

    std::string scheme = "file://";
    switch (info.path_info.fs_info().fs_type()) {
    case staros::FileStoreType::S3:
        scheme = "s3://";
        break;
    case staros::FileStoreType::HDFS:
        scheme = "hdfs://";
        break;
    case staros::FileStoreType::AZBLOB:
        scheme = "azblob://";
        break;
    case staros::FileStoreType::ADLS2:
        scheme = "adls2://";
        break;
    case staros::FileStoreType::GS:
        scheme = "gs://";
        break;
    default:
        return absl::InvalidArgumentError("Unknown shard storage scheme!");
    }
    return scheme;
}

absl::StatusOr<fslib::Configuration> StarOSWorker::build_conf_from_shard_info(const ShardInfo& info,
                                                                              const Configuration* initial_conf) {
    // use the remote fsroot as the default cache identifier
    return info.fslib_conf_from_this(need_enable_cache(info), "", initial_conf);
}

absl::StatusOr<std::pair<std::shared_ptr<std::string>, std::shared_ptr<fslib::FileSystem>>>
StarOSWorker::new_shared_filesystem(std::string_view scheme, const Configuration& conf) {
    std::string cache_key = get_cache_key(scheme, conf);

    // Lookup LRU cache
    auto value_or = find_fs_cache(cache_key);
    if (value_or.ok()) {
        VLOG(9) << "Share filesystem";
        return value_or;
    }

    VLOG(9) << "Create a new filesystem";

    // Create a new instance of FileSystem
    auto fs_or = fslib::FileSystemFactory::new_filesystem(scheme, conf);
    if (!fs_or.ok()) {
        return fs_or.status();
    }
    // turn unique_ptr to shared_ptr
    std::shared_ptr<fslib::FileSystem> fs = std::move(fs_or).value();

    // Put the FileSysatem into LRU cache
    std::unique_lock l(_cache_mtx);
    value_or = find_fs_cache(cache_key);
    if (value_or.ok()) {
        VLOG(9) << "Share filesystem";
        return value_or;
    }
    auto fs_cache_key = insert_fs_cache(cache_key, fs);

    return std::make_pair(std::move(fs_cache_key), std::move(fs));
}

std::string StarOSWorker::get_cache_key(std::string_view scheme, const Configuration& conf) {
    // Take the SHA-256 hash value as the cache key
    SHA256Digest sha256;
    sha256.update(scheme.data(), scheme.size());
    for (const auto& [k, v] : conf) {
        sha256.update(k.data(), k.size());
        sha256.update(v.data(), v.size());
    }
    sha256.digest();
    return sha256.hex();
}

std::shared_ptr<std::string> StarOSWorker::insert_fs_cache(const std::string& key,
                                                           const std::shared_ptr<FileSystem>& fs) {
    std::shared_ptr<std::string> fs_cache_key(new std::string(key), [](std::string* key) {
        auto worker = get_staros_worker();
        if (worker) {
            worker->erase_fs_cache(*key);
        }
        delete key;
    });

    CacheKey cache_key(key);
    auto value = new CacheValue(fs_cache_key, fs);
    // Charged 1 plus its handle and key, as `fs_cache_capacity` assumes.
    DCHECK_EQ(kFsCacheKeySize, key.size());
    auto handle = _fs_cache->insert(cache_key, value, 1, cache_value_deleter);
    if (handle == nullptr) {
        delete value;
        return nullptr;
    }

    _fs_cache->release(handle);
    return fs_cache_key;
}

void StarOSWorker::erase_fs_cache(const std::string& key) {
    CacheKey cache_key(key);
    _fs_cache->erase(key);
}

std::shared_ptr<fslib::FileSystem> StarOSWorker::lookup_fs_cache(const std::shared_ptr<std::string>& key) {
    if (key == nullptr) {
        return nullptr;
    }
    return lookup_fs_cache(*key);
}

std::shared_ptr<fslib::FileSystem> StarOSWorker::lookup_fs_cache(const std::string& key) {
    auto value_or = find_fs_cache(key);
    if (!value_or.ok()) {
        return nullptr;
    }

    return value_or->second;
}

absl::StatusOr<std::pair<std::shared_ptr<std::string>, std::shared_ptr<fslib::FileSystem>>> StarOSWorker::find_fs_cache(
        const std::string& key) {
    if (key.empty()) {
        return absl::InvalidArgumentError("key is empty");
    }

    CacheKey cache_key(key);
    auto handle = _fs_cache->lookup(cache_key);
    if (handle == nullptr) {
        return absl::NotFoundError(key + " not found");
    }

    DeferOp op([this, handle] { _fs_cache->release(handle); });

    auto value = static_cast<CacheValue*>(_fs_cache->value(handle));

    auto fs_cache_ttl_sec = config::starlet_filesystem_instance_cache_ttl_sec;
    if (fs_cache_ttl_sec >= 0) {
        int32_t duration = MonotonicSeconds() - value->created_time_sec;
        if (duration > fs_cache_ttl_sec) {
            return absl::NotFoundError(key + " is expired");
        }
    }

    // The value->key may be expired in a very short critical moment.
    // At that moment, the value->key is not referenced by anyone but it's shared_ptr deleter haven't be executed,
    // so the item haven't be removed from cache yet.
    // In this situation, this function will return a null key and a valid fs instance.
    // So the caller cannot assume the returned key always valid.
    return std::make_pair(value->key.lock(), value->fs);
}

Status to_status(const absl::Status& absl_status) {
    switch (absl_status.code()) {
    case absl::StatusCode::kOk:
        return Status::OK();
    case absl::StatusCode::kAlreadyExists:
        return Status::AlreadyExist(fmt::format("starlet err {}", absl_status.message()));
    case absl::StatusCode::kOutOfRange:
        return Status::InvalidArgument(fmt::format("starlet err {}", absl_status.message()));
    case absl::StatusCode::kInvalidArgument:
        return Status::InvalidArgument(fmt::format("starlet err {}", absl_status.message()));
    case absl::StatusCode::kNotFound:
        return Status::NotFound(fmt::format("starlet err {}", absl_status.message()));
    case absl::StatusCode::kResourceExhausted:
        return Status::ResourceBusy(fmt::format("starlet err {}", absl_status.message()));
    default:
        return Status::InternalError(fmt::format("starlet err {}", absl_status.message()));
    }
}

void init_staros_worker(const std::shared_ptr<starcache::StarCache>& star_cache) {
    if (std::atomic_load(&g_starlet) != nullptr) {
        return;
    }

    if (star_cache) {
        (void)fslib::set_star_cache(star_cache);
    }

    // skip staros reinit aws sdk
    staros::starlet::fslib::skip_aws_init_api = true;

    staros::starlet::common::GFlagsUtils::UpdateFlagValue("cachemgr_threadpool_size",
                                                          std::to_string(config::starlet_cache_thread_num));
    staros::starlet::common::GFlagsUtils::UpdateFlagValue("fs_stream_buffer_size_bytes",
                                                          std::to_string(config::starlet_fs_stream_buffer_size_bytes));
    staros::starlet::common::GFlagsUtils::UpdateFlagValue("fs_enable_buffer_prefetch",
                                                          std::to_string(config::starlet_fs_read_prefetch_enable));
    staros::starlet::common::GFlagsUtils::UpdateFlagValue(
            "fs_buffer_prefetch_threadpool_size", std::to_string(config::starlet_fs_read_prefetch_threadpool_size));

    FLAGS_fslib_s3_virtual_address_domainlist = config::starlet_s3_virtual_address_domainlist;
    // use the same configuration as the external query
    FLAGS_fslib_s3client_max_connections = config::object_storage_max_connection;
    FLAGS_fslib_s3client_max_items = config::starlet_s3_client_max_cache_capacity;
    FLAGS_fslib_s3client_max_instance_per_item = config::starlet_s3_client_num_instances_per_cache;
    FLAGS_fslib_s3client_nonread_max_retries = config::starlet_fslib_s3client_nonread_max_retries;
    FLAGS_fslib_s3client_nonread_retry_scale_factor = config::starlet_fslib_s3client_nonread_retry_scale_factor;
    FLAGS_fslib_s3client_connect_timeout_ms = config::starlet_fslib_s3client_connect_timeout_ms;
    FLAGS_fslib_s3client_use_list_objects_v1 = config::s3_use_list_objects_v1;
    if (auto timeout = starlet_request_timeout_ms(config::object_storage_request_timeout_ms,
                                                  config::enable_poco_client_for_aws_sdk)) {
        FLAGS_fslib_s3client_request_timeout_ms = *timeout;
    }
    fslib::FLAGS_delete_files_max_key_in_batch = config::starlet_delete_files_max_key_in_batch;
    apply_starlet_upload_threshold_configs();

    fslib::FLAGS_use_star_cache = config::starlet_use_star_cache;
    fslib::FLAGS_star_cache_async_init = config::starlet_star_cache_async_init;
    fslib::FLAGS_star_cache_write_overwrite = config::starlet_star_cache_write_overwrite;
    fslib::FLAGS_star_cache_mem_size_percent = config::starlet_star_cache_mem_size_percent;
    fslib::FLAGS_star_cache_mem_size_bytes = config::starlet_star_cache_mem_size_bytes;
    fslib::FLAGS_star_cache_disk_size_percent = config::starlet_star_cache_disk_size_percent;
    fslib::FLAGS_star_cache_disk_size_bytes = config::starlet_star_cache_disk_size_bytes;
    fslib::FLAGS_star_cache_block_size_bytes = config::starlet_star_cache_block_size_bytes;

    staros::starlet::StarletConfig starlet_config;
    starlet_config.rpc_port = config::starlet_port;
    auto worker = std::make_shared<StarOSWorker>();
    auto starlet = std::make_shared<staros::starlet::Starlet>(worker);
    // Publish the worker only after the starlet runtime exists, so a reader that observes a
    // non-null worker never finds a null starlet behind it.
    std::atomic_store(&g_starlet, starlet);
    std::atomic_store(&g_worker, std::move(worker));
    starlet->init(starlet_config);
    starlet->start();
}

void shutdown_staros_worker() {
    // Retire both globals before tearing anything down, the reverse of the publish order in
    // `init_staros_worker()`, so an operation that has not fetched them yet sees null and fails
    // with a status instead of entering a runtime that is going away.
    //
    // Neither object is necessarily destroyed here. An operation that fetched them first holds a
    // strong reference and keeps them alive until it finishes; this function only drops the
    // process-wide one. `Starlet::stop()` is idempotent and `~Starlet()` does nothing beyond it
    // once stopped, so a deferred destruction on the last in-flight thread is cheap and safe.
    LOG(INFO) << "Retiring the global StarOS worker and starlet runtime, later filesystem "
                 "operations will fail with a status ...";
    std::atomic_store(&g_worker, std::shared_ptr<StarOSWorker>());
    auto starlet = std::atomic_exchange(&g_starlet, std::shared_ptr<staros::starlet::Starlet>());
    if (starlet != nullptr) {
        starlet->stop();
    }

    LOG(INFO) << "Executing starlet shutdown hooks ...";
    staros::starlet::common::ShutdownHook::shutdown();
}

// must keep each config the same
void update_staros_starcache() {
    if (fslib::FLAGS_use_star_cache != config::starlet_use_star_cache) {
        fslib::FLAGS_use_star_cache = config::starlet_use_star_cache;
        (void)fslib::star_cache_init(fslib::FLAGS_use_star_cache);
    }

    if (fslib::FLAGS_star_cache_mem_size_percent != config::starlet_star_cache_mem_size_percent) {
        fslib::FLAGS_star_cache_mem_size_percent = config::starlet_star_cache_mem_size_percent;
        (void)fslib::star_cache_update_memory_quota_percent(fslib::FLAGS_star_cache_mem_size_percent);
    }

    if (fslib::FLAGS_star_cache_mem_size_bytes != config::starlet_star_cache_mem_size_bytes) {
        fslib::FLAGS_star_cache_mem_size_bytes = config::starlet_star_cache_mem_size_bytes;
        (void)fslib::star_cache_update_memory_quota_bytes(fslib::FLAGS_star_cache_mem_size_bytes);
    }
}

void set_starlet_in_shutdown() {
    auto starlet = get_starlet();
    if (starlet) {
        starlet->on_shutdown();
    }
}

#ifdef BE_TEST
void set_staros_worker_for_test(std::shared_ptr<StarOSWorker> worker) {
    std::atomic_store(&g_worker, std::move(worker));
}

std::shared_ptr<staros::starlet::Starlet> swap_starlet_for_test(std::shared_ptr<staros::starlet::Starlet> starlet) {
    return std::atomic_exchange(&g_starlet, std::move(starlet));
}
#endif

} // namespace starrocks
#endif // USE_STAROS
