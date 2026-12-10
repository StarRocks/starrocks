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

#include <vector>

#include "column/chunk.h"

namespace starrocks {

MultiOlapTableSink::MultiOlapTableSink(ObjectPool* pool, const std::vector<TExpr>& texprs)
        : _pool(pool), _texprs(texprs) {}

Status MultiOlapTableSink::init(const TDataSink& sink, RuntimeState* state) {
    Status status;
    for (const auto& olap_table_sink : sink.multi_olap_table_sinks) {
        auto olap_sink = std::make_unique<OlapTableSink>(_pool, _texprs, &status, state);
        RETURN_IF_ERROR(status);
        RETURN_IF_ERROR(olap_sink->init(olap_table_sink, state));
        _sinks.emplace_back(std::move(olap_sink));
    }
    // Each sink but the last hands the chunk on to the next one, which routes the rows again (see _send_chunk).
    for (size_t i = 0; i + 1 < _sinks.size(); ++i) {
        _sinks[i]->set_keep_chunk_unpadded(true);
    }

    return status;
}

Status MultiOlapTableSink::prepare(RuntimeState* state) {
    for (auto& sink : _sinks) {
        RETURN_IF_ERROR(sink->prepare(state));
    }
    return Status::OK();
}

Status MultiOlapTableSink::send_chunk(RuntimeState* state, Chunk* chunk) {
    return _send_chunk(state, chunk, false);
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
    return _send_chunk(state, chunk, true);
}

// The inner sinks write the rows of one load: the first one to the partitions of the table, the others to the temp
// partitions an online optimize double-writes (FE OlapTableSink.complete()). The others must write exactly the rows the
// first one sent to those partitions, and route each row by the values the first one routed it by.
//
// The first sink may change the chunk as it validates it. A load plan has no output exprs, so the sink validates the
// given chunk in place: it fills in the auto-increment ids and replaces the nullable column of each NOT NULL slot with
// its data column. The chunk then no longer shows which rows held a NULL there, and a sink that validated it again
// would accept those rows and write whatever value lies under the NULL. So the others get only the rows the first one
// sent: the chunk itself when it sent them all, as unwrapping the columns then lost nothing, else a copy of those rows.
// With a load plan they thus keep the auto-increment ids the first one allocated, which the temp partitions must hold
// too.
//
// The first sink pads the CHAR values with zeros after it routed the rows; init() has it pad them in a chunk of its
// own, so the others get the values the rows were routed by. The rewrite of a partition routes the values it reads
// back, from which storage strips the padding: routed by the padded values, a key would land in another tablet of the
// temp partition than its rewritten row, and a row would match no LIST partition on a CHAR column.
//
// FE disables automatic partition creation in the other sinks, so only the first one returns EAgain, and does so before
// the others see the chunk; OlapTableSinkOperator then sends the same chunk again.
Status MultiOlapTableSink::_send_chunk(RuntimeState* state, Chunk* chunk, bool nonblocking) {
    if (_sinks.empty()) {
        return Status::OK();
    }
    auto send = [state, nonblocking](OlapTableSink* sink, Chunk* rows) {
        return nonblocking ? sink->send_chunk_nonblocking(state, rows) : sink->send_chunk(state, rows);
    };
    OlapTableSink* first = _sinks[0].get();
    RETURN_IF_ERROR(send(first, chunk));
    if (_sinks.size() == 1) {
        return Status::OK();
    }

    Chunk* sent = chunk;
    ChunkUniquePtr sent_copy;
    const std::vector<uint16_t>& sent_rows = first->sent_rows();
    if (sent_rows.size() < chunk->num_rows()) {
        if (sent_rows.empty()) {
            return Status::OK();
        }
        std::vector<uint32_t> indexes(sent_rows.begin(), sent_rows.end());
        sent_copy = chunk->clone_empty_with_slot(indexes.size());
        sent_copy->append_selective(*chunk, indexes.data(), 0, indexes.size());
        sent = sent_copy.get();
    }
    for (size_t i = 1; i < _sinks.size(); ++i) {
        RETURN_IF_ERROR(send(_sinks[i].get(), sent));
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
        RETURN_IF_ERROR(sink->try_close(state));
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
    for (auto& sink : _sinks) {
        RETURN_IF_ERROR(sink->close(state, close_status));
    }
    return Status::OK();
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
