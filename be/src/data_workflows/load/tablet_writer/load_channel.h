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

#pragma once

#include <bthread/mutex.h>

#include <ctime>
#include <memory>
#include <ostream>
#include <unordered_map>
#include <unordered_set>

#include "base/uid_util.h"
#include "column/vectorized_fwd.h"
#include "common/compiler_util.h"
#include "common/status.h"
#include "common/statusor.h"
#include "common/tracer_fwd.h"
#include "data_workflows/load/tablet_writer/tablets_channel.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/Types_types.h"
#include "gen_cpp/internal_service.pb.h"
#include "gutil/macros.h"
#include "runtime/mem_tracker.h"
#include "runtime/serde/protobuf_chunk_serde.h"

namespace brpc {
class Controller;
}

namespace starrocks {

class Cache;
class TabletsChannel;
class LoadChannel;
class LoadChannelMgr;
class OlapTableSchemaParam;
class RuntimeProfile;
class DiagnoseDaemon;
class BrpcStubCache;
class MetricRegistry;
class TableMetricsManager;

namespace lake {
class TabletManager;
}

struct LoadChannelOpenContext {
    brpc::Controller* cntl;
    const PTabletWriterOpenRequest* request;
    PTabletWriterOpenResult* response;
    google::protobuf::Closure* done;
    int64_t receive_rpc_time_ns;
};

// A LoadChannel manages tablets channels for all indexes
// corresponding to a certain load job
class LoadChannel {
    using LakeTabletManager = lake::TabletManager;

public:
    LoadChannel(LoadChannelMgr* mgr, LakeTabletManager* lake_tablet_mgr, DiagnoseDaemon* diagnose_daemon,
                BrpcStubCache* brpc_stub_cache, const UniqueId& load_id, int64_t txn_id,
                const std::string& txn_trace_parent, int64_t timeout_s, std::unique_ptr<MemTracker> mem_tracker,
                MetricRegistry* metrics = nullptr, TableMetricsManager* table_metrics_mgr = nullptr);

    ~LoadChannel();

    DISALLOW_COPY_AND_MOVE(LoadChannel);

    void set_profile_config(const PLoadChannelProfileConfig& config);

    // Open a new load channel if it does not exist.
    // NOTE: This method may be called multiple times, and each time with a different |request|.
    void open(const LoadChannelOpenContext& open_context);

    void add_chunk(const PTabletWriterAddChunkRequest& request, PTabletWriterAddBatchResult* response);

    void add_chunks(const PTabletWriterAddChunksRequest& request, PTabletWriterAddBatchResult* response);

    void add_segment(brpc::Controller* cntl, const PTabletWriterAddSegmentRequest* request,
                     PTabletWriterAddSegmentResult* response, google::protobuf::Closure* done,
                     const timespec& deadline);

    void cancel(const std::string& reason);

    void abort();

    void abort(const TabletsChannelKey& key, const std::vector<int64_t>& tablet_ids, const std::string& reason);

    time_t last_updated_time() const { return _last_updated_time.load(std::memory_order_relaxed); }

    const UniqueId& load_id() const { return _load_id; }

    int64_t txn_id() const { return _txn_id; }

    int64_t timeout() const { return _timeout_s; }

    std::shared_ptr<TabletsChannel> get_tablets_channel(const TabletsChannelKey& key);

    // Used only by segment replication; other channel lookups keep their existing lock behavior.
    StatusOr<std::shared_ptr<TabletsChannel>> get_tablets_channel_until(const TabletsChannelKey& key,
                                                                        const timespec& deadline);

    MemTracker* mem_tracker() { return _mem_tracker.get(); }

    Span get_span() { return _span; }

    void report_profile(PTabletWriterAddBatchResult* result, bool print_profile);

    void diagnose(const std::string& remote_ip, const PLoadDiagnoseRequest* request, PLoadDiagnoseResult* response);
    void get_load_replica_status(const std::string& remote_ip, const PLoadReplicaStatusRequest* request,
                                 PLoadReplicaStatusResult* response);

private:
    void _remove_tablets_channel(const TabletsChannelKey& key);
    void _add_chunk(Chunk* chunk, const MonotonicStopWatch* watch, const PTabletWriterAddChunkRequest& request,
                    PTabletWriterAddBatchResult* response);
    Status _build_chunk_meta(const ChunkPB& pb_chunk);
    // Deserializes the chunk of `request`: with the meta of the channel's first chunk, or for a chunk that holds
    // only some of the load's columns (PTabletWriterAddChunkRequest.flexible_column_subset) with its own.
    Status _deserialize_request_chunk(const PTabletWriterAddChunkRequest& request, Chunk& chunk,
                                      faststring* uncompressed_buffer);
    Status _deserialize_chunk(const serde::ProtobufChunkMeta& meta, const ChunkPB& pchunk, Chunk& chunk,
                              faststring* uncompressed_buffer);
    bool _should_enable_profile();
    std::vector<std::shared_ptr<TabletsChannel>> _get_all_channels();
    Status _update_and_serialize_profile(std::string* serialized_profile, bool print_profile);
    void _check_and_log_timeout_rpc(const std::string& rpc_name, int64_t cost_ms, int64_t timeout_ms);

    LoadChannelMgr* _load_mgr;
    [[maybe_unused]] LakeTabletManager* _lake_tablet_mgr;
    DiagnoseDaemon* _diagnose_daemon;
    BrpcStubCache* _brpc_stub_cache;
    MetricRegistry* _metrics = nullptr;
    TableMetricsManager* _table_metrics_mgr = nullptr;
    UniqueId _load_id;
    int64_t _txn_id;
    int64_t _timeout_s;
    std::atomic<bool> _has_chunk_meta;
    mutable bthread::Mutex _chunk_meta_lock;
    serde::ProtobufChunkMeta _chunk_meta;
    // The type of every slot of _record_desc, for the chunks that hold only some of them. Built under
    // _chunk_meta_lock by the first such chunk.
    std::atomic<bool> _has_slot_types{false};
    std::unordered_map<SlotId, TypeDescriptor> _slot_types;
    std::shared_ptr<OlapTableSchemaParam> _schema;
    std::unique_ptr<RecordDescriptor> _record_desc;

    std::unique_ptr<MemTracker> _mem_tracker;
    std::atomic<time_t> _last_updated_time;

    // Put profile before _tablets_channels to avoid TabletsChannel use profile in destructor
    // The root profile named "LoadChannel"
    std::shared_ptr<RuntimeProfile> _root_profile;
    // The profile named "Channel" for each BE
    RuntimeProfile* _profile;

    // lock protect the tablets channel map
    bthread::Mutex _lock;
    // key -> tablets channel
    std::map<TabletsChannelKey, std::shared_ptr<TabletsChannel>> _tablets_channels;
    std::atomic<bool> _cancelled{false};
    std::atomic<bool> _closed{false};

    Span _span;
    size_t _num_chunk{0};
    size_t _num_segment = 0;

    int64_t _create_time_ns;
    bool _enable_profile{false};
    int64_t _big_query_profile_threshold_ns{-1};
    int64_t _runtime_profile_report_interval_ns = std::numeric_limits<int64_t>::max();
    std::atomic<int64_t> _last_report_time_ns{0};
    std::atomic<bool> _final_report{false};
    std::atomic<bool> _is_reporting_profile{false};

    RuntimeProfile::Counter* _index_num = nullptr;
    RuntimeProfile::Counter* _peak_memory_usage = nullptr;
    RuntimeProfile::Counter* _deserialize_chunk_count = nullptr;
    RuntimeProfile::Counter* _deserialize_chunk_timer = nullptr;
    RuntimeProfile::Counter* _profile_report_count = nullptr;
    RuntimeProfile::Counter* _profile_report_timer = nullptr;
    RuntimeProfile::Counter* _profile_serialized_size = nullptr;
    RuntimeProfile::Counter* _open_request_count = nullptr;
    RuntimeProfile::Counter* _open_request_pending_timer = nullptr;
};

inline std::ostream& operator<<(std::ostream& os, const LoadChannel& load_channel) {
    os << "LoadChannel(id=" << print_id(load_channel.load_id())
       << ", last_update_time=" << static_cast<uint64_t>(load_channel.last_updated_time()) << ")";
    return os;
}

} // namespace starrocks
