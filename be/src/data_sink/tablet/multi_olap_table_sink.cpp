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

#include "data_sink/tablet/multi_olap_table_sink.h"

#include "column/chunk.h"
#include "column/column_viewer.h"
#include "column/vectorized_fwd.h"
#include "exprs/expr_context.h"
#include "exprs/expr_factory.h"

namespace starrocks {

MultiOlapTableSink::MultiOlapTableSink(ObjectPool* pool, const std::vector<TExpr>& texprs)
        : _pool(pool), _texprs(texprs) {}

Status MultiOlapTableSink::init(const TDataSink& sink, RuntimeState* state) {
    Status status;
    for (const auto& olap_table_sink : sink.multi_olap_table_sinks) {
        // All sub-sinks share the fragment output exprs and broadcast the same chunk (double-write).
        auto olap_sink = std::make_unique<OlapTableSink>(_pool, _texprs, &status, state);
        RETURN_IF_ERROR(status);
        RETURN_IF_ERROR(olap_sink->init(olap_table_sink, state));
        _sinks.emplace_back(std::move(olap_sink));
    }
    return status;
}

Status MultiOlapTableSink::prepare(RuntimeState* state) {
    for (auto& sink : _sinks) {
        if (sink != _sinks.front()) {
            sink->set_first_sink(_sinks.front().get());
        }
        sink->set_update_immutable_partitions_inline();
        RETURN_IF_ERROR(sink->prepare(state));
    }
    return Status::OK();
}

Status MultiOlapTableSink::send_chunk(RuntimeState* state, Chunk* chunk) {
    for (size_t i = 0; i < _sinks.size(); ++i) {
        RETURN_IF_ERROR(_send_to_sink(state, i, chunk, false));
    }
    return Status::OK();
}

Status MultiOlapTableSink::open(RuntimeState* state) {
    for (auto& sink : _sinks) {
        RETURN_IF_ERROR(sink->open(state));
    }
    return Status::OK();
}

Status MultiOlapTableSink::try_open(RuntimeState* state) {
    for (auto& sink : _sinks) {
        RETURN_IF_ERROR(sink->try_open(state));
    }
    return Status::OK();
}

bool MultiOlapTableSink::is_open_done() {
    for (auto& sink : _sinks) {
        if (!sink->is_open_done()) {
            return false;
        }
    }
    return true;
}

Status MultiOlapTableSink::open_wait() {
    for (auto& sink : _sinks) {
        RETURN_IF_ERROR(sink->open_wait());
    }
    return Status::OK();
}

Status MultiOlapTableSink::send_chunk_nonblocking(RuntimeState* state, Chunk* chunk) {
    for (size_t i = 0; i < _sinks.size(); ++i) {
        RETURN_IF_ERROR(_send_to_sink(state, i, chunk, true));
    }
    return Status::OK();
}

bool MultiOlapTableSink::is_full() {
    for (auto& sink : _sinks) {
        if (sink->is_full()) {
            return true;
        }
    }
    return false;
}

Status MultiOlapTableSink::try_close(RuntimeState* state) {
    for (auto& sink : _sinks) {
        Status st = sink->try_close(state);
        if (!st.ok()) {
            // A sink that still owes the cancellation of its channels gives it once its partition request is done,
            // in its try_close(): keep calling it, and keep the operator calling until then.
            bool deferred = false;
            for (auto& other : _sinks) {
                if (other->is_close_deferred()) {
                    WARN_IF_ERROR(other->try_close(state), "cancel the channels of a double-write sink");
                    deferred |= other->is_close_deferred();
                }
            }
            return deferred ? Status::OK() : st;
        }
    }
    return Status::OK();
}

Status MultiOlapTableSink::close_wait(RuntimeState* state, Status close_status) {
    for (auto& sink : _sinks) {
        RETURN_IF_ERROR(sink->close_wait(state, close_status));
    }
    return Status::OK();
}

bool MultiOlapTableSink::is_close_done() {
    for (auto& sink : _sinks) {
        if (!sink->is_close_done()) {
            return false;
        }
    }
    return true;
}

Status MultiOlapTableSink::close(RuntimeState* state, const Status& close_status) {
    // Every sink is closed, so that a cancellation, or the failure of a sink, cancels the channels of all of them. A
    // sink whose partition request still runs returns the cancellation at once and cancels its channels later.
    Status first_error;
    for (auto& sink : _sinks) {
        Status st = sink->close(state, first_error.ok() ? close_status : first_error);
        if (first_error.ok() && !st.ok()) {
            first_error = std::move(st);
        }
    }
    return first_error;
}

// Broadcast the chunk to sub-sink `index` (double-write writes the same data to every sub-sink).
Status MultiOlapTableSink::_send_to_sink(RuntimeState* state, size_t index, Chunk* chunk, bool nonblocking) {
    auto& sink = _sinks[index];
    return nonblocking ? sink->send_chunk_nonblocking(state, chunk) : sink->send_chunk(state, chunk);
}

RuntimeProfile* MultiOlapTableSink::profile() {
    RuntimeProfile* profile = nullptr;
    for (auto& sink : _sinks) {
        if (profile == nullptr) {
            profile = sink->profile();
        } else {
            profile->merge(sink->profile());
        }
    }
    return profile;
}

void MultiOlapTableSink::add_olap_table_sink(std::unique_ptr<OlapTableSink> sink) {
    _sinks.emplace_back(std::move(sink));
}

std::unique_ptr<OlapTableSink>& MultiOlapTableSink::get_olap_table_sink(int index) {
    return _sinks[index];
}

void MultiOlapTableSink::set_profile(RuntimeProfile* profile) {
    for (auto& sink : _sinks) {
        sink->set_profile(profile);
    }
}

} // namespace starrocks
