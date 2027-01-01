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

#include "compute_env/data_stream/sender_queue.h"

#include <atomic>
#include <iterator>
#include <vector>

#include "base/compression/block_compression.h"
#include "base/string/faststring.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/uid_util.h"
#include "column/chunk.h"
#include "common/logging.h"
#include "common/runtime_profile.h"
#include "compute_env/data_stream/data_stream_recvr.h"
#include "gen_cpp/data.pb.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_env.h"

namespace starrocks {

Status DataStreamRecvr::SenderQueue::_build_chunk_meta(const ChunkPB& pb_chunk) {
    if (UNLIKELY(pb_chunk.is_nulls().empty() || pb_chunk.slot_id_map().empty())) {
        return Status::InternalError("pb_chunk meta could not be empty");
    }

    _chunk_meta.slot_id_to_index.reserve(pb_chunk.slot_id_map().size());
    for (int i = 0; i < pb_chunk.slot_id_map().size(); i += 2) {
        _chunk_meta.slot_id_to_index[pb_chunk.slot_id_map()[i]] = pb_chunk.slot_id_map()[i + 1];
    }

    _chunk_meta.is_nulls.resize(pb_chunk.is_nulls().size());
    for (int i = 0; i < pb_chunk.is_nulls().size(); ++i) {
        _chunk_meta.is_nulls[i] = pb_chunk.is_nulls()[i];
    }

    _chunk_meta.is_consts.resize(pb_chunk.is_consts().size());
    for (int i = 0; i < pb_chunk.is_consts().size(); ++i) {
        _chunk_meta.is_consts[i] = pb_chunk.is_consts()[i];
    }

    size_t column_index = 0;
    _chunk_meta.types.resize(pb_chunk.is_nulls().size());
    std::set<SlotId> hit_flags;
    phmap::flat_hash_map<SlotId, TypeDescriptor> slot_id_to_type;
    for (const auto* slot : _recvr->_record_desc.slots()) {
        slot_id_to_type.insert({slot->id(), slot->type()});
    }
    for (const auto& kv : _chunk_meta.slot_id_to_index) {
        auto iter = slot_id_to_type.find(kv.first);
        if (iter != slot_id_to_type.end()) {
            _chunk_meta.types[kv.second] = iter->second;
            ++column_index;
            hit_flags.insert(kv.first);
        }
    }

    if (UNLIKELY(column_index != _chunk_meta.is_nulls.size())) {
        std::vector<std::pair<SlotId, size_t>> missing_pairs;
        for (const auto& kv : _chunk_meta.slot_id_to_index) {
            if (hit_flags.find(kv.first) == hit_flags.end()) {
                missing_pairs.emplace_back(kv.first, kv.second);
            }
        }
        std::stringstream ss;
        ss << "build chunk meta error";
        ss << ", fragment_instance_id=" << _recvr->fragment_instance_id();
        ss << ", node_id=" << _recvr->_dest_node_id;
        ss << ", missing pairs: ";
        for (const auto& kv : missing_pairs) {
            ss << "(slot:" << kv.first << ", index:" << kv.second << ") ";
        }
        std::string msg = ss.str();
        return Status::InternalError(msg);
    }

    // decode extra chunk meta
    if (!pb_chunk.extra_data_metas().empty()) {
        int extra_meta_size = pb_chunk.extra_data_metas().size();
        _chunk_meta.extra_data_metas.resize(extra_meta_size);
        for (int i = 0; i < extra_meta_size; i++) {
            auto extra_meta_pb = pb_chunk.extra_data_metas()[i];
            auto& extra_meta = _chunk_meta.extra_data_metas[i];
            extra_meta.type = TypeDescriptor::from_protobuf(extra_meta_pb.type_desc());
            extra_meta.is_null = extra_meta_pb.is_null();
            extra_meta.is_const = extra_meta_pb.is_const();
        }
    }
    return Status::OK();
}

Status DataStreamRecvr::SenderQueue::_deserialize_chunk(const ChunkPB& pchunk, Chunk* chunk, Metrics& metrics,
                                                        faststring* uncompressed_buffer) {
    if (pchunk.compress_type() == CompressionTypePB::NO_COMPRESSION) {
        SCOPED_TIMER(metrics.deserialize_chunk_timer);
        TRY_CATCH_BAD_ALLOC({
            serde::ProtobufChunkDeserializer des(_chunk_meta, &pchunk, _recvr->get_encode_level());
            ASSIGN_OR_RETURN(*chunk, des.deserialize(pchunk.data()));
        });
    } else {
        size_t uncompressed_size = 0;
        {
            SCOPED_TIMER(metrics.decompress_chunk_timer);
            const BlockCompressionCodec* codec = nullptr;
            RETURN_IF_ERROR(get_block_compression_codec(pchunk.compress_type(), &codec));
            uncompressed_size = pchunk.uncompressed_size();
            TRY_CATCH_BAD_ALLOC(uncompressed_buffer->resize(uncompressed_size));
            Slice output{uncompressed_buffer->data(), uncompressed_size};
            RETURN_IF_ERROR(codec->decompress(pchunk.data(), &output));
        }
        {
            SCOPED_TIMER(metrics.deserialize_chunk_timer);
            TRY_CATCH_BAD_ALLOC({
                std::string_view buff(reinterpret_cast<const char*>(uncompressed_buffer->data()), uncompressed_size);
                serde::ProtobufChunkDeserializer des(_chunk_meta, &pchunk, _recvr->get_encode_level());
                ASSIGN_OR_RETURN(*chunk, des.deserialize(buff));
            });
        }
    }
    return Status::OK();
}

DataStreamRecvr::NonPipelineSenderQueue::NonPipelineSenderQueue(DataStreamRecvr* parent_recvr, int32_t num_senders)
        : SenderQueue(parent_recvr), _num_remaining_senders(num_senders) {}

Status DataStreamRecvr::NonPipelineSenderQueue::get_chunk(Chunk** chunk, const int32_t driver_sequence) {
    std::unique_lock<Mutex> l(_lock);
    // wait until something shows up or we know we're done
    while (!_is_cancelled && _chunk_queue.empty() && _num_remaining_senders > 0) {
        VLOG_ROW << "wait arrival fragment_instance_id=" << _recvr->fragment_instance_id()
                 << " node=" << _recvr->dest_node_id();
        _data_arrival_cv.wait(l);
    }

    if (_is_cancelled) {
        return Status::Cancelled("Cancelled SenderQueue::get_chunk");
    }

    if (_chunk_queue.empty()) {
        return Status::OK();
    }

    *chunk = _chunk_queue.front().chunk_ptr.release();
    auto* closure = _chunk_queue.front().closure;
    auto queue_enter_time = _chunk_queue.front().queue_enter_time;
    auto& metrics = _recvr->_metrics[0];

    _recvr->_num_buffered_bytes -= _chunk_queue.front().chunk_bytes;
    VLOG_ROW << "DataStreamRecvr fetched #rows=" << (*chunk)->num_rows();
    _chunk_queue.pop_front();

    if (closure != nullptr) {
        COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - queue_enter_time);
        // When the execution thread is blocked and the Chunk queue exceeds the memory limit,
        // the execution thread will hold done and will not return, block brpc from sending packets,
        // and the execution thread will call run() to let brpc continue to send packets,
        // and there will be memory release
#ifndef BE_TEST
        MemTracker* prev_tracker = tls_thread_status.set_mem_tracker(RuntimeEnv::GetInstance()->process_mem_tracker());
        DeferOp op([&] { tls_thread_status.set_mem_tracker(prev_tracker); });
#endif

        closure->Run();
    }

    return Status::OK();
}

bool DataStreamRecvr::NonPipelineSenderQueue::has_chunk() {
    std::lock_guard<Mutex> l(_lock);
    if (_is_cancelled) {
        return true;
    }

    if (_chunk_queue.empty() && _num_remaining_senders > 0) {
        return false;
    }

    return true;
}

// try_get_chunk will only be used when has_chunk return true(explicitly or implicitly).
bool DataStreamRecvr::NonPipelineSenderQueue::try_get_chunk(Chunk** chunk) {
    std::lock_guard<Mutex> l(_lock);
    if (_is_cancelled) {
        return false;
    }

    if (_chunk_queue.empty()) {
        DCHECK_EQ(_num_remaining_senders, 0);
        return false;
    } else {
        *chunk = _chunk_queue.front().chunk_ptr.release();
        _recvr->_num_buffered_bytes -= _chunk_queue.front().chunk_bytes;
        auto* closure = _chunk_queue.front().closure;
        auto queue_enter_time = _chunk_queue.front().queue_enter_time;
        auto& metrics = _recvr->get_metrics_round_robin();
        VLOG_ROW << "DataStreamRecvr fetched #rows=" << (*chunk)->num_rows();
        _chunk_queue.pop_front();
        if (closure != nullptr) {
            COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - queue_enter_time);
            closure->Run();
        }
        return true;
    }
}

Status DataStreamRecvr::NonPipelineSenderQueue::add_chunks(const PTransmitChunkParams& request, Metrics& metrics,
                                                           ::google::protobuf::Closure** done) {
    return add_chunks<false>(request, metrics, done);
}

Status DataStreamRecvr::NonPipelineSenderQueue::add_chunks_and_keep_order(const PTransmitChunkParams& request,
                                                                          Metrics& metrics,
                                                                          ::google::protobuf::Closure** done) {
    return add_chunks<true>(request, metrics, done);
}

template <bool keep_order>
Status DataStreamRecvr::NonPipelineSenderQueue::add_chunks(const PTransmitChunkParams& request, Metrics& metrics,
                                                           ::google::protobuf::Closure** done) {
    DCHECK(request.chunks_size() > 0);
    int32_t be_number = request.be_number();
    int64_t sequence = request.sequence();
    ScopedTimer<MonotonicStopWatch> wait_timer(metrics.wait_lock_timer);
    {
        std::lock_guard<Mutex> l(_lock);
        wait_timer.stop();
        if (_is_cancelled) {
            return Status::OK();
        }
        if (!keep_order) {
            // TODO(zc): Do we really need this check?
            auto iter = _packet_seq_map.find(be_number);
            if (iter != _packet_seq_map.end()) {
                if (iter->second >= sequence) {
                    LOG(WARNING) << "packet already exist [cur_packet_id=" << iter->second
                                 << " receive_packet_id=" << sequence << "]";
                    return Status::OK();
                }
                iter->second = sequence;
            } else {
                _packet_seq_map.emplace(be_number, sequence);
            }
        } else {
            _max_processed_sequences.lazy_emplace(be_number, [be_number](const auto& ctor) { ctor(be_number, -1); });

            _buffered_chunk_queues.lazy_emplace(be_number, [be_number](const auto& ctor) {
                ctor(be_number, phmap::flat_hash_map<int64_t, ChunkQueue>());
            });
        }

        // Following situation will match the following condition.
        // Sender send a packet failed, then close the channel.
        // but closed packet reach first, then the failed packet.
        // Then meet the assert
        // we remove the assert
        // DCHECK_GT(_num_remaining_senders, 0);
        if (_num_remaining_senders <= 0) {
            DCHECK(_sender_eos_set.end() != _sender_eos_set.find(be_number));
            return Status::OK();
        }
        // We only need to build chunk meta on first chunk
        if (_chunk_meta.types.empty()) {
            SCOPED_TIMER(metrics.deserialize_chunk_timer);
            auto& pchunk = request.chunks(0);
            RETURN_IF_ERROR(_build_chunk_meta(pchunk));
        }
    }

    ChunkQueue chunks;
    size_t total_chunk_bytes = 0;
    faststring uncompressed_buffer;

    for (auto i = 0; i < request.chunks().size(); ++i) {
        auto& pchunk = request.chunks().Get(i);
        int64_t chunk_bytes = pchunk.data().size();
        ChunkUniquePtr chunk = std::make_unique<Chunk>();
        RETURN_IF_ERROR(_deserialize_chunk(pchunk, chunk.get(), metrics, &uncompressed_buffer));
        ChunkItem item{chunk_bytes, std::move(chunk), nullptr};
        chunks.emplace_back(std::move(item));
        total_chunk_bytes += chunk_bytes;
    }
    COUNTER_UPDATE(metrics.bytes_received_counter, total_chunk_bytes);

    wait_timer.start();
    {
        std::lock_guard<Mutex> l(_lock);
        wait_timer.stop();

        // _is_cancelled may be modified after checking _is_cancelled above,
        // because lock is release temporarily when deserializing chunk.
        if (_is_cancelled) {
            return Status::OK();
        }

        if (!keep_order) {
            const auto original_size = _chunk_queue.size();
            for (auto& item : chunks) {
                _chunk_queue.emplace_back(std::move(item));
            }
            bool has_new_chunks = _chunk_queue.size() > original_size;
            if (has_new_chunks && done != nullptr && _recvr->exceeds_limit(total_chunk_bytes)) {
                _chunk_queue.back().closure = *done;
                _chunk_queue.back().queue_enter_time = MonotonicNanos();
                COUNTER_UPDATE(metrics.closure_block_counter, 1);
                *done = nullptr;
            }
            _recvr->_num_buffered_bytes += total_chunk_bytes;
            _data_arrival_cv.notify_one();
        } else {
            auto& chunk_queues = _buffered_chunk_queues[be_number];

            if (!chunks.empty() && done != nullptr && _recvr->exceeds_limit(total_chunk_bytes)) {
                chunks.back().closure = *done;
                chunks.back().queue_enter_time = MonotonicNanos();
                COUNTER_UPDATE(metrics.closure_block_counter, 1);
                *done = nullptr;
            }

            // The queue in chunk_queues cannot be changed, so it must be
            // assigned to chunk_queues after local_chunk_queue is initialized
            // Otherwise, other threads may see the intermediate state because
            // the initialization of local_chunk_queue is beyond mutex
            chunk_queues[sequence] = std::move(chunks);

            phmap::flat_hash_map<int64_t, ChunkQueue>::iterator it;
            int64_t& max_processed_sequence = _max_processed_sequences[be_number];

            // max_processed_sequence + 1 means the first unprocessed sequence
            while ((it = chunk_queues.find(max_processed_sequence + 1)) != chunk_queues.end()) {
                ChunkQueue& unprocessed_chunk_queue = (*it).second;

                // Now, all the packets with sequance <= unprocessed_sequence have been received
                // so chunks of unprocessed_sequence can be flushed to ready queue
                for (auto& item : unprocessed_chunk_queue) {
                    _chunk_queue.emplace_back(std::move(item));
                }

                chunk_queues.erase(it);
                ++max_processed_sequence;
            }

            _recvr->_num_buffered_bytes += total_chunk_bytes;
        }
    }
    return Status::OK();
}

void DataStreamRecvr::NonPipelineSenderQueue::decrement_senders(int be_number) {
    std::lock_guard<Mutex> l(_lock);
    if (_sender_eos_set.end() != _sender_eos_set.find(be_number)) {
        return;
    }
    _sender_eos_set.insert(be_number);
    DCHECK_GT(_num_remaining_senders, 0);
    _num_remaining_senders--;
    VLOG_FILE << "decremented senders: fragment_instance_id=" << print_id(_recvr->fragment_instance_id())
              << " node_id=" << _recvr->dest_node_id() << " #senders=" << _num_remaining_senders
              << " be_number=" << be_number;
    if (_num_remaining_senders == 0) {
        _data_arrival_cv.notify_all();
    }
}

void DataStreamRecvr::NonPipelineSenderQueue::cancel() {
    {
        std::lock_guard<Mutex> l(_lock);
        if (_is_cancelled) {
            return;
        }
        _is_cancelled = true;
        VLOG_QUERY << "cancelled stream: _fragment_instance_id=" << _recvr->fragment_instance_id()
                   << " node_id=" << _recvr->dest_node_id();
    }
    // Wake up all threads waiting to produce/consume batches.  They will all
    // notice that the stream is cancelled and handle it.
    _data_arrival_cv.notify_all();

    {
        std::lock_guard<Mutex> l(_lock);
        clean_buffer_queues();
    }
}

void DataStreamRecvr::NonPipelineSenderQueue::close() {
    // If _is_cancelled is not set to true, there may be concurrent send
    // which add batch to _batch_queue. The batch added after _batch_queue
    // is clear will be memory leak
    std::lock_guard<Mutex> l(_lock);
    _is_cancelled = true;

    clean_buffer_queues();
}

void DataStreamRecvr::NonPipelineSenderQueue::clean_buffer_queues() {
    auto& metrics = _recvr->_metrics[0];
    for (auto& item : _chunk_queue) {
        if (item.closure != nullptr) {
            COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - item.queue_enter_time);
            item.closure->Run();
        }
    }
    _chunk_queue.clear();
    for (auto& [_, chunk_queues] : _buffered_chunk_queues) {
        for (auto& [_, chunk_queue] : chunk_queues) {
            for (auto& item : chunk_queue) {
                if (item.closure != nullptr) {
                    item.closure->Run();
                }
            }
        }
    }
    _buffered_chunk_queues.clear();
}

DataStreamRecvr::PipelineSenderQueue::PipelineSenderQueue(DataStreamRecvr* parent_recvr, int32_t num_senders,
                                                          int32_t degree_of_parallism)
        : SenderQueue(parent_recvr), _num_remaining_senders(num_senders), _chunk_queue_states(degree_of_parallism) {
    for (int i = 0; i < degree_of_parallism; i++) {
        _chunk_queues.emplace_back();
    }

    if (parent_recvr->_is_merging) {
        _producer_token = std::make_unique<ChunkQueue::producer_token_t>(_chunk_queues[0]);
    }
}

Status DataStreamRecvr::PipelineSenderQueue::get_chunk(Chunk** chunk, const int32_t driver_sequence) {
    if (_is_cancelled) {
        return Status::Cancelled("Cancelled SenderQueueForPipeline::get_chunk");
    }
    size_t index = _is_pipeline_level_shuffle ? driver_sequence : 0;
    auto& chunk_queue = _chunk_queues[index];
    auto& chunk_queue_state = _chunk_queue_states[index];
    auto& metrics = _recvr->_metrics[driver_sequence];

    ChunkItem item;
    if (!chunk_queue.try_dequeue(item)) {
        chunk_queue_state.unpluging = false;
        VLOG_ROW << "DataStreamRecvr no new data, stop unpluging";
        return Status::OK();
    }
    DeferOp defer_op([&]() {
        auto* closure = item.closure;
        if (closure != nullptr) {
#ifndef BE_TEST
            MemTracker* prev_tracker =
                    tls_thread_status.set_mem_tracker(RuntimeEnv::GetInstance()->process_mem_tracker());
            DeferOp op([&] { tls_thread_status.set_mem_tracker(prev_tracker); });
#endif
            COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - item.queue_enter_time);
            closure->Run();
            chunk_queue_state.blocked_closure_num--;
        }
    });

    if (item.chunk_ptr == nullptr) {
        ChunkUniquePtr chunk_ptr = std::make_unique<Chunk>();
        faststring uncompressed_buffer;
        RETURN_IF_ERROR(_deserialize_chunk(item.pchunk, chunk_ptr.get(), metrics, &uncompressed_buffer));
        *chunk = chunk_ptr.release();
    } else {
        *chunk = item.chunk_ptr.release();
    }
    VLOG_ROW << "DataStreamRecvr fetched #rows=" << (*chunk)->num_rows();

    _total_chunks--;
    _recvr->_num_buffered_bytes -= item.chunk_bytes;
    auto* peak_counter =
            item.peak_buffer_mem_bytes != nullptr ? item.peak_buffer_mem_bytes : metrics.peak_buffer_mem_bytes;
    COUNTER_ADD(peak_counter, -static_cast<int64_t>(item.chunk_bytes));
    return Status::OK();
}

bool DataStreamRecvr::PipelineSenderQueue::has_chunk() {
    if (_is_cancelled) {
        return true;
    }
    if (_chunk_queues[0].size_approx() == 0 && _num_remaining_senders > 0) {
        return false;
    }
    return true;
}

bool DataStreamRecvr::PipelineSenderQueue::try_get_chunk(Chunk** chunk) {
    if (_is_cancelled) {
        return false;
    }
    auto& chunk_queue = _chunk_queues[0];
    auto& chunk_queue_state = _chunk_queue_states[0];
    auto& metrics = _recvr->get_metrics_round_robin();
    ChunkItem item;
    if (!chunk_queue.try_dequeue(item)) {
        return false;
    }
    DCHECK(item.chunk_ptr != nullptr);
    *chunk = item.chunk_ptr.release();
    VLOG_ROW << "DataStreamRecvr fetched #rows=" << (*chunk)->num_rows();
    auto* closure = item.closure;
    if (closure != nullptr) {
        COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - item.queue_enter_time);
        closure->Run();
        chunk_queue_state.blocked_closure_num--;
    }
    _total_chunks--;
    _recvr->_num_buffered_bytes -= item.chunk_bytes;
    auto* peak_counter =
            item.peak_buffer_mem_bytes != nullptr ? item.peak_buffer_mem_bytes : metrics.peak_buffer_mem_bytes;
    COUNTER_ADD(peak_counter, -static_cast<int64_t>(item.chunk_bytes));
    return true;
}

Status DataStreamRecvr::PipelineSenderQueue::add_chunks(const PTransmitChunkParams& request, Metrics& metrics,
                                                        ::google::protobuf::Closure** done) {
    return add_chunks<false>(request, metrics, done);
}

Status DataStreamRecvr::PipelineSenderQueue::add_chunks_and_keep_order(const PTransmitChunkParams& request,
                                                                       Metrics& metrics,
                                                                       ::google::protobuf::Closure** done) {
    return add_chunks<true>(request, metrics, done);
}

void DataStreamRecvr::PipelineSenderQueue::decrement_senders(int be_number) {
    {
        std::lock_guard<Mutex> l(_lock);
        if (UNLIKELY(_sender_eos_set.find(be_number) != _sender_eos_set.end())) {
            LOG(ERROR) << "More than one EOS from " << be_number << " in fragment "
                       << print_id(_recvr->fragment_instance_id()) << " on node " << _recvr->dest_node_id();
            return;
        }
        _sender_eos_set.insert(be_number);
        _dynamic_senders.erase(be_number);
        // Decrement under _lock so try_update_senders' reject-at-zero check cannot interleave
        // with the transition to zero (a registration must never resurrect a finished stream).
        _num_remaining_senders--;
    }
    VLOG_FILE << "decremented senders: fragment_instance_id=" << print_id(_recvr->fragment_instance_id())
              << " node_id=" << _recvr->dest_node_id() << " #senders=" << _num_remaining_senders
              << " be_number=" << be_number;
    DCHECK(_num_remaining_senders >= 0);
}

Status DataStreamRecvr::PipelineSenderQueue::try_update_senders(int be_number, bool unregister) {
    std::lock_guard<Mutex> l(_lock);
    if (_is_cancelled) {
        return Status::Cancelled("receiver is cancelled");
    }
    if (_is_closed) {
        // The exchange source already closed this queue (e.g. LIMIT short-circuit). Accepting a
        // registration would silently drop the new instance's output; compensation is moot.
        if (unregister) {
            return Status::OK();
        }
        return Status::InternalError("receiver is closed");
    }
    if (!unregister) {
        if (_num_remaining_senders <= 0) {
            // All known senders already sent EOS; the exchange source may have latched
            // is_finished(). A late registration must not resurrect the stream.
            return Status::InternalError("receiver has already finished");
        }
        if (_sender_eos_set.find(be_number) != _sender_eos_set.end()) {
            return Status::InternalError("sender has already finished");
        }
        if (!_dynamic_senders.insert(be_number).second) {
            // Idempotent: the coordinator may retry after an ambiguous RPC timeout.
            return Status::OK();
        }
        _num_remaining_senders++;
        VLOG_FILE << "registered sender: fragment_instance_id=" << print_id(_recvr->fragment_instance_id())
                  << " node_id=" << _recvr->dest_node_id() << " #senders=" << _num_remaining_senders
                  << " be_number=" << be_number;
        return Status::OK();
    }
    // Unregister compensates for an aborted instance add: the sender was registered but
    // never deployed, so it will never send EOS itself.
    if (_sender_eos_set.find(be_number) != _sender_eos_set.end()) {
        return Status::OK();
    }
    if (_dynamic_senders.erase(be_number) == 0) {
        // Unknown sender: the registration never landed here — or has not landed YET. Register
        // and unregister are independent RPCs on a multi-threaded pool with no ordering
        // guarantee, so a compensating unregister can execute before the delayed register it
        // compensates; without a tombstone that register would then increment the sender count
        // for an instance that will never deploy, hanging the receiver until query timeout.
        // Tombstone the be_number (registration rejects be_numbers in _sender_eos_set). Safe:
        // the coordinator reserves dynamic be_numbers monotonically and never reuses one, so
        // this cannot shadow a static sender's future EOS.
        _sender_eos_set.insert(be_number);
        return Status::OK();
    }
    _num_remaining_senders--;
    VLOG_FILE << "unregistered sender: fragment_instance_id=" << print_id(_recvr->fragment_instance_id())
              << " node_id=" << _recvr->dest_node_id() << " #senders=" << _num_remaining_senders
              << " be_number=" << be_number;
    return Status::OK();
}

void DataStreamRecvr::PipelineSenderQueue::cancel() {
    _is_cancelled = true;
    clean_buffer_queues();
}

void DataStreamRecvr::PipelineSenderQueue::close() {
    {
        // Under _lock so an in-flight try_update_senders either fully precedes or fully
        // follows the close transition.
        std::lock_guard<Mutex> l(_lock);
        _is_closed = true;
    }
    clean_buffer_queues();
}

struct ClosureDeleter {
    void operator()(google::protobuf::Closure* p) const { p->Run(); };
};

void DataStreamRecvr::PipelineSenderQueue::clean_buffer_queues() {
    // Closures are run with the process tracker (as they come from bRPC context), but the caller's
    // TLS tracker must be restored after this function returns.
    MemTracker* prev_tracker = tls_thread_status.set_mem_tracker(nullptr);
    DeferOp restore_tracker([&] { tls_thread_status.set_mem_tracker(prev_tracker); });
    // avoid run closure in lock scope; closures are declared after restore_tracker so they are
    // destroyed (Run) while the process tracker is active, before the caller's tracker is restored.
    std::vector<std::unique_ptr<google::protobuf::Closure, ClosureDeleter>> closures;

    std::lock_guard<Mutex> l(_lock);
    auto& metrics = _recvr->_metrics[0];
    for (size_t i = 0; i < _chunk_queues.size(); i++) {
        auto& chunk_queue = _chunk_queues[i];
        auto& chunk_queue_state = _chunk_queue_states[i];
        ChunkItem item;
        while (chunk_queue.size_approx() > 0) {
            if (chunk_queue.try_dequeue(item)) {
                if (item.closure != nullptr) {
                    COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - item.queue_enter_time);
                    closures.emplace_back(item.closure);
                    chunk_queue_state.blocked_closure_num--;
                }
                --_total_chunks;
                _recvr->_num_buffered_bytes -= item.chunk_bytes;
                auto* peak_counter = item.peak_buffer_mem_bytes != nullptr ? item.peak_buffer_mem_bytes
                                                                           : metrics.peak_buffer_mem_bytes;
                COUNTER_ADD(peak_counter, -static_cast<int64_t>(item.chunk_bytes));
            }
        }
    }
    for (auto& [_, chunk_queues] : _buffered_chunk_queues) {
        for (auto& [_, chunk_queue] : chunk_queues) {
            for (auto& item : chunk_queue) {
                if (item.closure != nullptr) {
                    COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - item.queue_enter_time);
                    closures.emplace_back(item.closure);
                }
            }
            chunk_queue.clear();
        }
    }
}

void DataStreamRecvr::PipelineSenderQueue::check_leak_closure() {
    std::lock_guard<Mutex> l(_lock);
    for (size_t i = 0; i < _chunk_queues.size(); i++) {
        auto& chunk_queue = _chunk_queues[i];
        ChunkItem item;
        while (chunk_queue.size_approx() > 0) {
            if (chunk_queue.try_dequeue(item)) {
                if (item.closure != nullptr) {
                    DCHECK(false) << "leak closure detected";
                    LOG(WARNING) << "leak closure detected in fragment:" << print_id(_recvr->fragment_instance_id());
                }
            }
        }
    }

    for (auto& [_, chunk_queues] : _buffered_chunk_queues) {
        for (auto& [_, chunk_queue] : chunk_queues) {
            for (auto& item : chunk_queue) {
                if (item.closure != nullptr) {
                    DCHECK(false) << "leak closure detected";
                    LOG(WARNING) << "leak closure detected in fragment:" << print_id(_recvr->fragment_instance_id());
                }
            }
        }
    }
}

Status DataStreamRecvr::PipelineSenderQueue::try_to_build_chunk_meta(const PTransmitChunkParams& request,
                                                                     Metrics& metrics) {
    // We only need to build chunk meta on first chunk and not use_pass_through
    // By using pass through, chunks are transmitted in shared memory without ser/deser
    // So there is no need to build chunk meta.
    if (request.use_pass_through()) {
        return Status::OK();
    }
    if (_is_chunk_meta_built) {
        return Status::OK();
    }
    // add_chunks() has checked _is_cancelled, but the receiver can be closed and its fragment torn down from here on.
    TEST_SYNC_POINT("DataStreamRecvr::PipelineSenderQueue::try_to_build_chunk_meta:before_lock");

    ScopedTimer<MonotonicStopWatch> wait_timer(metrics.wait_lock_timer);
    std::lock_guard<Mutex> l(_lock);
    wait_timer.stop();

    if (_is_chunk_meta_built) {
        return Status::OK();
    }
    // The receiver may have been closed since add_chunks() checked _is_cancelled, and then its fragment
    // (with the descriptors behind _recvr->_record_desc) may be freed at any time. Closing cancels this queue
    // before it takes _lock, so the cancellation is seen here, while the fragment is still alive.
    if (_is_cancelled) {
        return Status::OK();
    }

    SCOPED_TIMER(metrics.deserialize_chunk_timer);
    auto& pchunk = request.chunks(0);
    RETURN_IF_ERROR(_build_chunk_meta(pchunk));
    _is_chunk_meta_built = true;

    return Status::OK();
}

StatusOr<DataStreamRecvr::PipelineSenderQueue::ChunkList>
DataStreamRecvr::PipelineSenderQueue::get_chunks_from_pass_through(int32_t sender_id, size_t& total_chunk_bytes) {
    ChunkUniquePtrVector swap_chunks;
    std::vector<size_t> swap_bytes;
    _recvr->_pass_through_context.pull_chunks(sender_id, &swap_chunks, &swap_bytes);
    DCHECK(swap_chunks.size() == swap_bytes.size());
    ChunkList chunks;
    for (size_t i = 0; i < swap_chunks.size(); i++) {
        // The sending and receiving of chunks from _pass_through_context may out of order, and
        // considering the following sequences:
        // 1. add chunk_1 to _pass_through_context and send request_1
        // 2. add chunk_2 to _pass_through_context and send request_2
        // 3. receive request_1 and get both chunk_1 and chunk_2
        // 4. receive request_2 and get nothing
        // So one receiving may receive two or more chunks, and we need to use the chunk's driver_sequence
        // but not the request's driver_sequence
        chunks.emplace_back(swap_bytes[i], swap_chunks[i].second, nullptr, std::move(swap_chunks[i].first));
        total_chunk_bytes += swap_bytes[i];
    }
    return chunks;
}

template <bool need_deserialization>
StatusOr<DataStreamRecvr::PipelineSenderQueue::ChunkList> DataStreamRecvr::PipelineSenderQueue::get_chunks_from_request(
        const PTransmitChunkParams& request, Metrics& metrics, size_t& total_chunk_bytes) {
    ChunkList chunks;
    faststring uncompressed_buffer;
    for (auto i = 0; i < request.chunks().size(); i++) {
        auto& pchunk = request.chunks().Get(i);
        int32_t driver_sequence = _is_pipeline_level_shuffle ? request.driver_sequences(i) : -1;
        int64_t chunk_bytes = pchunk.data().size();
        if constexpr (need_deserialization) {
            ChunkUniquePtr chunk = std::make_unique<Chunk>();
            RETURN_IF_ERROR(_deserialize_chunk(pchunk, chunk.get(), metrics, &uncompressed_buffer));
            chunks.emplace_back(chunk_bytes, driver_sequence, nullptr, std::move(chunk));
        } else {
            chunks.emplace_back(chunk_bytes, driver_sequence, nullptr, pchunk);
        }
        total_chunk_bytes += chunk_bytes;
    }
    return chunks;
}

template <bool keep_order>
Status DataStreamRecvr::PipelineSenderQueue::add_chunks(const PTransmitChunkParams& request, Metrics& metrics,
                                                        ::google::protobuf::Closure** done) {
    if (keep_order) {
        DCHECK(!request.has_is_pipeline_level_shuffle() && !request.is_pipeline_level_shuffle());
    }
    const bool use_pass_through = request.use_pass_through();
    DCHECK(!(keep_order && use_pass_through));
    DCHECK(request.chunks_size() > 0 || use_pass_through);
    if (_is_cancelled || _num_remaining_senders <= 0) {
        VLOG_ROW << print_id(request.finst_id()) << " adds chunks to "
                 << (_is_cancelled ? "cancelled queue" : "ended queue");
        return Status::OK();
    }

    RETURN_IF_ERROR(try_to_build_chunk_meta(request, metrics));
    if (!use_pass_through && !_is_chunk_meta_built) {
        // Cancelled before the chunk meta was built: there is no meta to deserialize the chunks with.
        return Status::OK();
    }

    size_t total_chunk_bytes = 0;
    _is_pipeline_level_shuffle = request.has_is_pipeline_level_shuffle() && request.is_pipeline_level_shuffle();

    // NOTE: in the merge scenario, chunk is obtained through try_get_chunk and its return type is not Status.
    // there is no chance to handle deserialize error, so the lazy deserialization is not supported now,
    // we can change related interface's defination to do this later.
    ChunkList chunks;
    ASSIGN_OR_RETURN(chunks,
                     use_pass_through
                             ? get_chunks_from_pass_through(request.sender_id(), total_chunk_bytes)
                             : (keep_order ? get_chunks_from_request<true>(request, metrics, total_chunk_bytes)
                                           : get_chunks_from_request<false>(request, metrics, total_chunk_bytes)));
    COUNTER_UPDATE(use_pass_through ? metrics.bytes_pass_through_counter : metrics.bytes_received_counter,
                   total_chunk_bytes);

    if (_is_cancelled) {
        return Status::OK();
    }

    if (keep_order) {
        const int32_t be_number = request.be_number();
        const int32_t sequence = request.sequence();
        Status failure_status = Status::OK();
        std::vector<google::protobuf::Closure*> closures_to_run;
        {
            ScopedTimer<MonotonicStopWatch> wait_timer(metrics.wait_lock_timer);
            std::lock_guard<Mutex> l(_lock);
            wait_timer.stop();

            if (_is_cancelled) {
                LOG(ERROR) << "Cancelled receiver cannot add_chunk for keep order!";
                return Status::OK();
            }

            _max_processed_sequences.lazy_emplace(be_number, [be_number](const auto& ctor) { ctor(be_number, -1); });

            _buffered_chunk_queues.lazy_emplace(be_number, [be_number](const auto& ctor) {
                ctor(be_number, phmap::flat_hash_map<int64_t, ChunkList>());
            });

            auto& chunk_queues = _buffered_chunk_queues[be_number];

            if (!chunks.empty() && done != nullptr && _recvr->exceeds_limit(total_chunk_bytes)) {
                chunks.back().closure = *done;
                chunks.back().queue_enter_time = MonotonicNanos();
                COUNTER_UPDATE(metrics.closure_block_counter, 1);
                *done = nullptr;
            }

            // The queue in chunk_queues cannot be changed, so it must be
            // assigned to chunk_queues after local_chunk_queue is initialized
            // Otherwise, other threads may see the intermediate state because
            // the initialization of local_chunk_queue is beyond mutex
            chunk_queues[sequence] = std::move(chunks);

            phmap::flat_hash_map<int64_t, ChunkList>::iterator it;
            int64_t& max_processed_sequence = _max_processed_sequences[be_number];

            // max_processed_sequence + 1 means the first unprocessed sequence
            while ((it = chunk_queues.find(max_processed_sequence + 1)) != chunk_queues.end()) {
                ChunkList& unprocessed_chunk_queue = (*it).second;
                bool failed = false;

                // Now, all the packets with sequance <= unprocessed_sequence have been received
                // so chunks of unprocessed_sequence can be flushed to ready queue
                for (auto item_it = unprocessed_chunk_queue.begin(); item_it != unprocessed_chunk_queue.end();
                     ++item_it) {
                    auto& item = *item_it;
                    size_t chunk_bytes = item.chunk_bytes;
                    auto* closure = item.closure;
                    item.peak_buffer_mem_bytes = metrics.peak_buffer_mem_bytes;
                    // Charge before publishing: short_circuit/cleanup can observe the item as
                    // soon as it is enqueued and must subtract the same counter it was charged to.
                    _recvr->_num_buffered_bytes += chunk_bytes;
                    COUNTER_ADD(metrics.peak_buffer_mem_bytes, chunk_bytes);
                    if (UNLIKELY(!_chunk_queues[0].enqueue(*_producer_token, std::move(item)))) {
                        _recvr->_num_buffered_bytes -= chunk_bytes;
                        COUNTER_ADD(metrics.peak_buffer_mem_bytes, -static_cast<int64_t>(chunk_bytes));
                        auto take_closures = [&](ChunkList& pending_queue, ChunkList::iterator first,
                                                 bool is_current_request) {
                            for (auto next = first; next != pending_queue.end(); ++next) {
                                auto* undelivered = next->closure;
                                next->closure = nullptr;
                                if (undelivered == nullptr) {
                                    continue;
                                }
                                if (is_current_request && done != nullptr && *done == nullptr) {
                                    *done = undelivered;
                                } else {
                                    closures_to_run.push_back(undelivered);
                                }
                            }
                        };

                        // Items from item_it onward were not published. Move their closures
                        // out and clear the item pointers so cleanup cannot run them again.
                        bool is_current_sequence = sequence == it->first;
                        take_closures(unprocessed_chunk_queue, item_it, is_current_sequence);

                        // If a previously buffered sequence failed first, the current
                        // request's batch was not published either; reject it as a whole.
                        if (!is_current_sequence) {
                            auto cur_it = chunk_queues.find(sequence);
                            if (cur_it != chunk_queues.end()) {
                                take_closures(cur_it->second, cur_it->second.begin(), true);
                                chunk_queues.erase(cur_it);
                            }
                        }

                        // Do not leave the partially published batch in the sorted map: a later
                        // request must not replay moved-from entries.
                        chunk_queues.erase(it);
                        failure_status = Status::InternalError("failed to enqueue chunk into pipeline sender queue");
                        failed = true;
                        break;
                    }
                    _chunk_queue_states[0].blocked_closure_num += closure != nullptr;
                    _total_chunks++;
                }
                if (failed) {
                    break;
                }
                chunk_queues.erase(it);
                ++max_processed_sequence;
            }
        }
        if (!closures_to_run.empty()) {
            MemTracker* prev_tracker = tls_thread_status.set_mem_tracker(nullptr);
            DeferOp restore_tracker([&] { tls_thread_status.set_mem_tracker(prev_tracker); });
            for (auto* closure : closures_to_run) {
                closure->Run();
            }
        }
        if (!failure_status.ok()) {
            return failure_status;
        }
    } else {
        // NOTICE: The enqueue process use a lock-free approach to avoid lock contention,
        // and double check is introduced to handle the exception cases like short circuit and cancel.
        // And it may lead to closure leak if it is not well handled.

        // remove the short-circuited chunks
        for (auto iter = chunks.begin(); iter != chunks.end();) {
            if (_is_pipeline_level_shuffle &&
                // First check here for short circuit compatibility without introducing a critical section
                _chunk_queue_states[iter->driver_sequence].is_short_circuited.load(std::memory_order_relaxed)) {
                total_chunk_bytes -= iter->chunk_bytes;
                chunks.erase(iter++);
                continue;
            }
            iter++;
        }

        if (!chunks.empty() && done != nullptr && _recvr->exceeds_limit(total_chunk_bytes)) {
            chunks.back().closure = *done;
            chunks.back().queue_enter_time = MonotonicNanos();
            COUNTER_UPDATE(metrics.closure_block_counter, 1);
            *done = nullptr;
        }

        for (auto chunk_it = chunks.begin(); chunk_it != chunks.end(); ++chunk_it) {
            auto& chunk = *chunk_it;
            int index = _is_pipeline_level_shuffle ? chunk.driver_sequence : 0;
            size_t chunk_bytes = chunk.chunk_bytes;
            auto* closure = chunk.closure;
            chunk.peak_buffer_mem_bytes = metrics.peak_buffer_mem_bytes;
            // Charge before publishing: short_circuit/cleanup can observe the item as
            // soon as it is enqueued and must subtract the same counter it was charged to.
            _recvr->_num_buffered_bytes += chunk_bytes;
            COUNTER_ADD(metrics.peak_buffer_mem_bytes, chunk_bytes);
            if (UNLIKELY(!_chunk_queues[index].enqueue(std::move(chunk)))) {
                _recvr->_num_buffered_bytes -= chunk_bytes;
                COUNTER_ADD(metrics.peak_buffer_mem_bytes, -static_cast<int64_t>(chunk_bytes));
                google::protobuf::Closure* undelivered_closure = closure;
                for (auto next = std::next(chunk_it); undelivered_closure == nullptr && next != chunks.end(); ++next) {
                    undelivered_closure = next->closure;
                }
                if (undelivered_closure != nullptr) {
                    if (done != nullptr && *done == nullptr) {
                        *done = undelivered_closure;
                    } else {
                        undelivered_closure->Run();
                    }
                }
                return Status::InternalError("failed to enqueue chunk into pipeline sender queue");
            }
            _chunk_queue_states[index].blocked_closure_num += closure != nullptr;
            _total_chunks++;
            // Double check here for short circuit compatibility without introducing a critical section
            if (_chunk_queue_states[index].is_short_circuited.load(std::memory_order_relaxed)) {
                MemTracker* prev_tracker = tls_thread_status.set_mem_tracker(nullptr);
                DeferOp restore_tracker([&] { tls_thread_status.set_mem_tracker(prev_tracker); });
                short_circuit(index);
                // We cannot early-return for short circuit, it may occur for parts of parallelism,
                // and the other parallelism may need to proceed.
            }
        }
    }

    // if senderqueue is cancelled clear all closure buffers
    if (_is_cancelled) {
        clean_buffer_queues();
    }

    return Status::OK();
}

void DataStreamRecvr::PipelineSenderQueue::short_circuit(const int32_t driver_sequence) {
    auto& chunk_queue_state = _chunk_queue_states[driver_sequence];
    auto& metrics = _recvr->_metrics[driver_sequence];
    chunk_queue_state.is_short_circuited.store(true, std::memory_order_relaxed);
    if (_is_pipeline_level_shuffle) {
        auto& chunk_queue = _chunk_queues[driver_sequence];
        ChunkItem item;
        while (chunk_queue.size_approx() > 0) {
            if (chunk_queue.try_dequeue(item)) {
                if (item.closure != nullptr) {
                    COUNTER_UPDATE(metrics.closure_block_timer, MonotonicNanos() - item.queue_enter_time);
                    item.closure->Run();
                    chunk_queue_state.blocked_closure_num--;
                }
                --_total_chunks;
                _recvr->_num_buffered_bytes -= item.chunk_bytes;
                auto* peak_counter = item.peak_buffer_mem_bytes != nullptr ? item.peak_buffer_mem_bytes
                                                                           : metrics.peak_buffer_mem_bytes;
                COUNTER_ADD(peak_counter, -static_cast<int64_t>(item.chunk_bytes));
            }
        }
    }
}

bool DataStreamRecvr::PipelineSenderQueue::has_output(const int32_t driver_sequence) {
    if (_is_cancelled.load()) {
        return false;
    }

    size_t index = _is_pipeline_level_shuffle ? driver_sequence : 0;
    size_t chunk_num = _chunk_queues[index].size_approx();
    auto& chunk_queue_state = _chunk_queue_states[index];
    auto& metrics = _recvr->_metrics[driver_sequence];
    // introduce an unplug mechanism similar to scan operator to reduce scheduling overhead

    // 1. in the unplug state, return true if there is a chunk, otherwise return false and exit the unplug state
    if (chunk_queue_state.unpluging) {
        if (chunk_num > 0) {
            return true;
        }
        chunk_queue_state.unpluging = false;
        return false;
    }
    // A LIMIT is waiting on this exchange: hand over what has arrived. Batching would hold the few rows a selective
    // scan finds until kUnplugBufferThreshold chunks are queued or every sender has finished, i.e. until all senders
    // have read all of their input, even though the first rows may already be enough to finish the query.
    if (_deliver_eagerly.load(std::memory_order_relaxed) && chunk_num > 0) {
        return true;
    }
    // 2. if this queue is not in the unplug state, try to batch as much chunk as possible before returning
    // @TODO need an adaptive strategy to determin this threshold
    if (chunk_num >= kUnplugBufferThreshold) {
        COUNTER_UPDATE(metrics.buffer_unplug_counter, 1);
        chunk_queue_state.unpluging = true;
        return true;
    }

    bool is_buffer_full = _recvr->_num_buffered_bytes > _recvr->_total_buffer_limit;
    // 3. if buffer is full and this queue has chunks, return true to release the buffer capacity ASAP
    if (is_buffer_full && chunk_num > 0) {
        return true;
    }
    // 4. if there is no new data, return true if this queue has chunks
    if (_num_remaining_senders == 0) {
        return chunk_num > 0;
    }
    // 5. if this queue has blocked closures, return true to release the closure ASAP to trigger the next transmit requests
    return chunk_queue_state.blocked_closure_num > 0;
}

bool DataStreamRecvr::PipelineSenderQueue::is_finished() const {
    return _is_cancelled || (_num_remaining_senders == 0 && _total_chunks == 0);
}

} // namespace starrocks
