// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exec/short_circuit.h"

#include "base/brpc/brpc.h"
#include "column/column_helper.h"
#include "column/mysql_row_buffer.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "common/status.h"
#include "common/util/thrift_util.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/result/buffer_control_block.h"
#include "connector_primitive/connector.h"
#include "data_sink/result/customized_result_writer.h"
#include "data_sink/result/http_result_writer.h"
#include "data_sink/result/statistic_result_writer.h"
#include "data_sink/result/variable_result_writer.h"
#include "exec/exec_env.h"
#include "exec/exec_factory.h"
#include "exec/scan_node.h"
#include "exec/short_circuit_hybrid.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "runtime/runtime_state.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"

namespace starrocks {
class MysqlResultMemorySink : public DataSink {
public:
    MysqlResultMemorySink(const vector<TExpr>& t_exprs, bool is_binary_format,
                          vector<std::unique_ptr<TFetchDataResult>>& results)
            : _t_exprs(t_exprs), _is_binary_format(is_binary_format), _results(results) {}

    ~MysqlResultMemorySink() override { delete _row_buffer; };

    Status prepare(RuntimeState* state) override {
        _row_buffer = new (std::nothrow) MysqlRowBuffer(_is_binary_format);

        RETURN_IF_ERROR(ExprFactory::create_expr_trees(state->obj_pool(), _t_exprs, &_output_expr_ctxs, state));
        RETURN_IF_ERROR(ExprExecutor::prepare(_output_expr_ctxs, state));
        return DataSink::prepare(state);
    }

    Status open(RuntimeState* state) override { return ExprExecutor::open(_output_expr_ctxs, state); }

    RuntimeProfile* profile() override { return nullptr; }

    Status send_chunk(RuntimeState* state, Chunk* chunk) override {
        // maybe refactor to reuse MysqlResultWriter
        int num_rows = chunk->num_rows();
        if (num_rows == 0) {
            return Status::OK();
        }
        auto result = std::make_unique<TFetchDataResult>();
        auto& result_rows = result->result_batch.rows;
        result_rows.resize(num_rows);

        Columns result_columns;
        // Step 1: compute expr
        int num_columns = _output_expr_ctxs.size();
        result_columns.reserve(num_columns);

        for (int i = 0; i < num_columns; ++i) {
            ASSIGN_OR_RETURN(ColumnPtr column, _output_expr_ctxs[i]->evaluate(chunk))
            column = _output_expr_ctxs[i]->root()->type().type == TYPE_TIME
                             ? ColumnHelper::convert_time_column_from_double_to_str(column)
                             : column;
            ColumnHelper::mark_binary_columns(column, _output_expr_ctxs[i]->root()->type());
            result_columns.emplace_back(std::move(column));
        }

        // Step 2: convert chunk to mysql row format row by row
        {
            _row_buffer->reserve(128);
            for (int i = 0; i < num_rows; ++i) {
                DCHECK_EQ(0, _row_buffer->length());
                if (_is_binary_format) {
                    _row_buffer->start_binary_row(num_columns);
                }
                for (auto& result_column : result_columns) {
                    if (_is_binary_format && !result_column->is_nullable()) {
                        _row_buffer->update_field_pos();
                    }
                    result_column->put_mysql_row_buffer(_row_buffer, i, _is_binary_format);
                }
                size_t len = _row_buffer->length();
                _row_buffer->move_content(&result_rows[i]);
                _row_buffer->reserve(len * 1.1);
            }
        }
        _results.emplace_back(std::move(result));
        return Status::OK();
    }

private:
    const std::vector<TExpr>& _t_exprs;
    const bool _is_binary_format;
    MysqlRowBuffer* _row_buffer;
    std::vector<std::unique_ptr<TFetchDataResult>>& _results;
    std::vector<ExprContext*> _output_expr_ctxs;
};

// Converts the rows with the same writer the pipeline engine uses for the sink type, but keeps them in memory for
// the short-circuit response instead of sending them through the result buffer.
class ResultWriterMemorySink final : public DataSink {
public:
    ResultWriterMemorySink(const std::vector<TExpr>& t_exprs, const TResultSink& t_sink,
                           std::vector<std::unique_ptr<TFetchDataResult>>& results)
            : _t_exprs(t_exprs), _t_sink(t_sink), _results(results) {}

    static bool is_supported(TResultSinkType::type type) {
        switch (type) {
        case TResultSinkType::HTTP_PROTOCAL:
        case TResultSinkType::STATISTIC:
        case TResultSinkType::VARIABLE:
        case TResultSinkType::CUSTOMIZED:
            return true;
        default:
            return false;
        }
    }

    Status prepare(RuntimeState* state) override {
        RETURN_IF_ERROR(DataSink::prepare(state));
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(state->obj_pool(), _t_exprs, &_output_expr_ctxs, state));
        RETURN_IF_ERROR(ExprExecutor::prepare(_output_expr_ctxs, state));

        _profile = state->obj_pool()->add(new RuntimeProfile("ResultMemorySink"));
        _profile->add_info_string("SinkType", to_string(_t_sink.type));
        // The writers require a buffer, but process_chunk() never puts anything in it.
        _unused_buffer = std::make_unique<BufferControlBlock>(state->fragment_instance_id(), 1);
        return _create_writer(state);
    }

    Status open(RuntimeState* state) override {
        RETURN_IF_ERROR(_writer->open(state));
        return ExprExecutor::open(_output_expr_ctxs, state);
    }

    Status send_chunk(RuntimeState* state, Chunk* chunk) override {
        if (chunk->num_rows() == 0) {
            return Status::OK();
        }
        ASSIGN_OR_RETURN(auto batches, _writer->process_chunk(chunk));
        if (batches.empty()) {
            return Status::OK();
        }
        // The response carries a single batch, so merge the batches a writer may have split the chunk into.
        auto& rows = batches[0]->result_batch.rows;
        for (size_t i = 1; i < batches.size(); ++i) {
            auto& other = batches[i]->result_batch.rows;
            rows.insert(rows.end(), std::make_move_iterator(other.begin()), std::make_move_iterator(other.end()));
        }
        _results.emplace_back(std::move(batches[0]));
        return Status::OK();
    }

    Status close(RuntimeState* state, const Status& exec_status) override {
        if (_closed) {
            return Status::OK();
        }
        ExprExecutor::close(_output_expr_ctxs, state);
        return DataSink::close(state, exec_status);
    }

    RuntimeProfile* profile() override { return _profile; }

private:
    Status _create_writer(RuntimeState* state) {
        auto* buffer = _unused_buffer.get();
        switch (_t_sink.type) {
        case TResultSinkType::HTTP_PROTOCAL:
            _writer = std::make_unique<HttpResultWriter>(buffer, _output_expr_ctxs, _profile, _t_sink.format);
            break;
        case TResultSinkType::STATISTIC:
            _writer = std::make_unique<StatisticResultWriter>(buffer, _output_expr_ctxs, _profile);
            break;
        case TResultSinkType::VARIABLE:
            _writer = std::make_unique<VariableResultWriter>(buffer, _output_expr_ctxs, _profile);
            break;
        case TResultSinkType::CUSTOMIZED:
            _writer = std::make_unique<CustomizedResultWriter>(buffer, _output_expr_ctxs, _profile);
            break;
        default:
            return Status::NotSupported(
                    strings::Substitute("Short circuit not support result sink: $0", to_string(_t_sink.type)));
        }
        return _writer->init(state);
    }

    const std::vector<TExpr>& _t_exprs;
    const TResultSink& _t_sink;
    std::vector<std::unique_ptr<TFetchDataResult>>& _results;
    std::vector<ExprContext*> _output_expr_ctxs;
    RuntimeProfile* _profile = nullptr;
    std::unique_ptr<BufferControlBlock> _unused_buffer;
    std::unique_ptr<ResultWriter> _writer;
};

ShortCircuitExecutor::~ShortCircuitExecutor() {
    close();
}

void ShortCircuitExecutor::close() {
    if (_closed) {
        return;
    }
    _closed = true;

    if (_runtime_state != nullptr) {
        if (_source != nullptr) {
            (void)_source->close(_runtime_state.get());
        }
        if (_sink != nullptr) {
            (void)_sink->close(_runtime_state.get(), Status::OK());
        }
        if (_fragment_dict_state != nullptr) {
            _fragment_dict_state->close(_runtime_state.get());
        }
    }
    return;
}

ShortCircuitExecutor::ShortCircuitExecutor(ExecEnv* exec_env)
        : _query_id(generate_uuid()), _fragment_instance_id(generate_uuid()), _exec_env(exec_env) {
    TQueryOptions query_options;
    TQueryGlobals query_globals;
    _runtime_state = std::make_shared<RuntimeState>(_query_id, _fragment_instance_id, query_options, query_globals,
                                                    &_exec_env->query_execution_services(), _exec_env);
    _fragment_dict_state = std::make_unique<FragmentDictState>();
    _runtime_state->set_fragment_dict_state(_fragment_dict_state.get());
    _runtime_state->init_instance_mem_tracker();
    _runtime_profile = _runtime_state->runtime_profile();
}

Status ShortCircuitExecutor::prepare(TExecShortCircuitParams& common_request) {
    SCOPED_TIMER(_runtime_profile->total_time_counter());
    SCOPED_TIMER(ADD_TIMER(_runtime_profile, "PrepareTime"));

    _common_request = &common_request;
    const TDescriptorTable& t_desc_tbl = _common_request->desc_tbl;
    const std::vector<TExpr>& output_exprs = _common_request->output_exprs;
    const TScanRange& scan_range = _common_request->scan_range;
    _enable_profile = _common_request->enable_profile;

    // build descs
    DescriptorTbl* desc_tbl = nullptr;
    RETURN_IF_ERROR(DescriptorTbl::create(runtime_state(), runtime_state()->obj_pool(), t_desc_tbl, &desc_tbl, 1024));
    runtime_state()->set_desc_tbl(desc_tbl);

    // build source
    int node_index = 0;
    RETURN_IF_ERROR(build_source_exec_helper(runtime_state()->obj_pool(), common_request.plan.nodes, &node_index,
                                             *desc_tbl, scan_range, &_source));

    // build sink
    const bool is_result_sink =
            _common_request->__isset.data_sink && _common_request->data_sink.type == TDataSinkType::RESULT_SINK;
    if (is_result_sink && ResultWriterMemorySink::is_supported(_common_request->data_sink.result_sink.type)) {
        _sink = std::make_unique<ResultWriterMemorySink>(output_exprs, _common_request->data_sink.result_sink,
                                                         _results);
    } else if (_common_request->__isset.data_sink &&
               !(is_result_sink &&
                 _common_request->data_sink.result_sink.type == TResultSinkType::type::MYSQL_PROTOCAL)) {
        // the rows do not go back in the response
        TPlanFragmentExecParams t_params;
        RETURN_IF_ERROR(DataSink::create_data_sink(runtime_state(), _common_request->data_sink, output_exprs, t_params,
                                                   0, _source->record_desc(), &_sink));
    } else {
        bool is_binary_format = _common_request->is_binary_row;
        _sink = std::make_unique<MysqlResultMemorySink>(output_exprs, is_binary_format, _results);
    }

    // prepare
    RETURN_IF_ERROR(_source->prepare(runtime_state()));
    RETURN_IF_ERROR(_sink->prepare(runtime_state()));

    return Status::OK();
}

Status ShortCircuitExecutor::execute() {
    SCOPED_TIMER(_runtime_profile->total_time_counter());
    SCOPED_TIMER(ADD_TIMER(_runtime_profile, "ExecuteTime"));

    RETURN_IF_ERROR(_source->open(runtime_state()));
    RETURN_IF_ERROR(_sink->open(runtime_state()));

    ChunkPtr chunk;
    bool eos = false;
    while (true) {
        if (eos) {
            break;
        }
        RETURN_IF_ERROR(_source->get_next(runtime_state(), &chunk, &eos));
        if (nullptr == chunk) {
            break;
        }
        eos = true;
        if (!_results.empty()) {
            _source->close(runtime_state());
            _finish = true;
            close();
            return Status::NotSupported("Not support multi result set yet");
        }
        RETURN_IF_ERROR(_sink->send_chunk(runtime_state(), chunk.get()));
    }
    _source->close(runtime_state());
    _finish = true;
    close();

    return Status::OK();
}

Status ShortCircuitExecutor::build_source_exec_helper(starrocks::ObjectPool* pool, std::vector<TPlanNode>& tnodes,
                                                      int* node_index, DescriptorTbl& descs,
                                                      const TScanRange& scan_range, starrocks::ExecNode** node) {
    TPlanNode& t_node = tnodes.at(*node_index);
    RETURN_IF_ERROR(build_source_exec_node(pool, t_node, descs, scan_range, node));

    _runtime_profile->add_child((*node)->runtime_profile(), true, nullptr);

    std::vector<ExecNode*> children;
    for (int i = 0; i < t_node.num_children; ++i) {
        ++(*node_index);
        starrocks::ExecNode* child;
        RETURN_IF_ERROR(build_source_exec_helper(pool, tnodes, node_index, descs, scan_range, &child));
        children.emplace_back(child);
    }
    (*node)->set_children(std::move(children));
    return Status::OK();
}

Status ShortCircuitExecutor::build_source_exec_node(starrocks::ObjectPool* pool, TPlanNode& t_node,
                                                    DescriptorTbl& descs, const TScanRange& scan_range,
                                                    starrocks::ExecNode** node) {
    switch (t_node.node_type) {
    case TPlanNodeType::OLAP_SCAN_NODE: {
        *node = pool->add(new ShortCircuitHybridScanNode(pool, t_node, descs, scan_range, *_common_request));
        break;
    }
    case TPlanNodeType::PROJECT_NODE:
    case TPlanNodeType::UNION_NODE: // values
        RETURN_IF_ERROR(ExecFactory::create_vectorized_node(runtime_state(), pool, t_node, descs, node));
        break;
    default:
        return Status::InternalError(strings::Substitute("Short circuit not support node: $0", t_node.node_type));
    }

    RETURN_IF_ERROR((*node)->init(t_node, runtime_state()));
    return Status::OK();
}

RuntimeState* ShortCircuitExecutor::runtime_state() {
    return _runtime_state.get();
}

Status ShortCircuitExecutor::fetch_data(brpc::Controller* cntl, PExecShortCircuitResult& response) {
    {
        SCOPED_TIMER(_runtime_profile->total_time_counter());
        SCOPED_TIMER(ADD_TIMER(_runtime_profile, "CloseTime"));

        //TODO need row count
        // response.set_affected_rows(runtime_state()->num_rows_load_sink_success());

        if (!_results.empty()) {
            DCHECK(_results.size() <= 1);
            uint8_t* buf = nullptr;
            uint32_t len = 0;
            ThriftSerializer ser(false, 4096);
            RETURN_IF_ERROR(ser.serialize(&_results[0]->result_batch, &len, &buf));
            cntl->response_attachment().append(buf, len);
        }
    }

    if (_enable_profile) {
        if (_sink != nullptr && _sink->profile() != nullptr) {
            _runtime_profile->add_child(_sink->profile(), true, nullptr);
        }
        TRuntimeProfileTree profileTree;
        _runtime_profile->to_thrift(&profileTree);
        uint8_t* buf = nullptr;
        uint32_t len = 0;
        ThriftSerializer ser(false, 4096);
        RETURN_IF_ERROR(ser.serialize(&profileTree, &len, &buf));
        response.set_profile((char*)buf, len);
    }
    return Status::OK();
}
} // namespace starrocks
