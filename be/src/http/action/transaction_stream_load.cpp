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

#include "http/action/transaction_stream_load.h"

#include <cstdint>
#include <deque>
#include <future>
#include <limits>
#include <sstream>
#include <utility>

// use string iequal
#include <event2/buffer.h>
#include <event2/bufferevent.h>
#include <event2/http.h>
#include <fmt/format.h>
#include <rapidjson/prettywriter.h>
#include <thrift/protocol/TDebugProtocol.h>

#include "base/auth/auth_info.h"
#include "base/json/json_util.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "common/config_ingest_fwd.h"
#include "common/config_rpc_client_fwd.h"
#include "common/logging.h"
#include "common/system/master_info.h"
#include "common/util/debug_util.h"
#include "common/util/thrift_client_cache.h"
#include "common/util/thrift_util.h"
#include "compute_env/load/http_load_params.h"
#include "compute_env/load/load_stream_mgr.h"
#include "compute_env/load/stream_context_mgr.h"
#include "compute_env/load/stream_load_context.h"
#include "compute_env/load/stream_load_pipe.h"
#include "compute_env/load_path/base_load_path_mgr.h"
#include "data_workflows/load/stream_load/stream_load_executor.h"
#include "data_workflows/load/stream_load/transaction_mgr.h"
#include "exec/exec_env.h"
#include "gen_cpp/FrontendService.h"
#include "gen_cpp/FrontendService_types.h"
#include "gen_cpp/HeartbeatService_types.h"
#include "http/utils.h"
#include "orchestration/stream_load_orchestrator.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_headers.h"
#include "platform/http/http_request.h"
#include "platform/http/http_response.h"
#include "platform/thrift_rpc_helper.h"
#include "runtime/byte_buffer.h"
#include "runtime/current_thread.h"

namespace starrocks {

#ifdef BE_TEST
extern TStreamLoadPutResult k_stream_load_put_result;
#endif

static TFileFormatType::type parse_stream_load_format(const std::string& format_str) {
    if (boost::iequals(format_str, "csv")) {
        return TFileFormatType::FORMAT_CSV_PLAIN;
    } else if (boost::iequals(format_str, "json")) {
        return TFileFormatType::FORMAT_JSON;
    } else if (boost::iequals(format_str, "gzip")) {
        return TFileFormatType::FORMAT_CSV_GZ;
    } else if (boost::iequals(format_str, "bzip2")) {
        return TFileFormatType::FORMAT_CSV_BZ2;
    } else if (boost::iequals(format_str, "lz4")) {
        return TFileFormatType::FORMAT_CSV_LZ4_FRAME;
    } else if (boost::iequals(format_str, "deflate")) {
        return TFileFormatType::FORMAT_CSV_DEFLATE;
    } else if (boost::iequals(format_str, "zstd")) {
        return TFileFormatType::FORMAT_CSV_ZSTD;
    }
    return TFileFormatType::FORMAT_UNKNOWN;
}

TransactionManagerAction::TransactionManagerAction(ExecEnv* exec_env, TransactionMgr* transaction_mgr)
        : _exec_env(exec_env), _transaction_mgr(transaction_mgr) {}

TransactionManagerAction::~TransactionManagerAction() = default;

static void _send_reply(HttpRequest* req, const std::string& str) {
    TEST_SYNC_POINT_CALLBACK("TransactionStreamLoad::send_reply", req);
    if (config::enable_stream_load_verbose_log) {
        LOG(INFO) << "transaction streaming load response: " << str;
    }
    HttpChannel::send_reply_json(req, HttpStatus::OK, str);
}

void TransactionManagerAction::_send_error_reply(HttpRequest* req, const Status& st) {
    auto ctx = std::make_unique<StreamLoadContext>(_exec_env->load_stream_mgr());
    ctx->label = req->header(HTTP_LABEL_KEY);

    auto str = ctx->to_resp_json(req->param(HTTP_TXN_OP_KEY), st);
    HttpChannel::send_reply_json(req, HttpStatus::OK, str);
}

void TransactionManagerAction::handle(HttpRequest* req) {
    Status st = Status::OK();
    std::string resp;

    auto txn_op = req->param(HTTP_TXN_OP_KEY);
    if (boost::iequals(txn_op, TXN_LIST)) {
        st = _transaction_mgr->list_transactions(req, &resp);
        return _send_reply(req, resp);
    }

    if (req->header(HTTP_LABEL_KEY).empty()) {
        return _send_error_reply(req, Status::InvalidArgument(fmt::format("empty label")));
    }

    // HTTP_TRANSACTION_TYPE header is used for multi-statement transactions and should only be sent to FE
    // (Frontend) nodes. BE (Backend) nodes cannot process multi-statement transaction requests.
    if (!req->header(HTTP_TRANSACTION_TYPE).empty()) {
        return _send_error_reply(
                req, Status::InvalidArgument(
                             "Multi-statement transaction requests can only be sent to FE nodes, not BE nodes"));
    }

    if (boost::iequals(txn_op, TXN_BEGIN)) {
        st = _transaction_mgr->begin_transaction(req, &resp);
    } else if (boost::iequals(txn_op, TXN_COMMIT) || boost::iequals(txn_op, TXN_PREPARE)) {
        st = _transaction_mgr->commit_transaction(req, &resp);
    } else if (boost::iequals(txn_op, TXN_ROLLBACK)) {
        st = _transaction_mgr->rollback_transaction(req, &resp);
    } else {
        return _send_error_reply(req,
                                 Status::InvalidArgument(fmt::format("unsupport transaction operation {}", txn_op)));
    }

    _send_reply(req, resp);
}

// Handle the resource acquired by the http request
class ResourceHandler {
public:
    // ctx has been referenced and locked outside
    ResourceHandler(StreamLoadContext* ctx) : _ctx(ctx) {
        DCHECK(_ctx != nullptr);
        DCHECK(!_ctx->lock.try_lock());
    }

    ~ResourceHandler() { release(); }

    StreamLoadContext* ctx() { return _ctx; }

    void release() {
        if (_released) {
            return;
        }
        _released = true;
        _ctx->lock.unlock();
        if (config::enable_stream_load_verbose_log) {
            LOG(INFO) << "release resource, " << _ctx->brief();
        }
        if (_ctx->unref()) {
            delete _ctx;
        }
        _ctx = nullptr;
    }

private:
    StreamLoadContext* _ctx;
    bool _released{false};
};

TransactionStreamLoadAction::TransactionStreamLoadAction(
        ExecEnv* exec_env, orchestration::StreamLoadOrchestrator* stream_load_orchestrator,
        TransactionMgr* transaction_mgr)
        : _exec_env(exec_env), _stream_load_orchestrator(stream_load_orchestrator), _transaction_mgr(transaction_mgr) {
    DCHECK(_stream_load_orchestrator != nullptr);
}

TransactionStreamLoadAction::~TransactionStreamLoadAction() = default;

void TransactionStreamLoadAction::_send_error_reply(HttpRequest* req, const Status& st) {
    auto ctx = std::make_unique<StreamLoadContext>(_exec_env->load_stream_mgr());
    ctx->label = req->header(HTTP_LABEL_KEY);

    auto str = ctx->to_resp_json(TXN_LOAD, st);
    HttpChannel::send_reply(req, str);
}

void TransactionStreamLoadAction::_finish_and_reply(HttpRequest* req, const std::string& reply) {
    ResourceHandler* handler = static_cast<ResourceHandler*>(req->handler_ctx());
    if (handler != nullptr) {
        // release StreamLoadContext lock before sending reply to the client,
        // otherwise client may meet TXN_IN_PROCESSING error. The reason is that
        // the client can send another load request quickly after receiving the
        // reply, but the lock has not been released, so the new request can not
        // acquire the lock, and meet the TXN_IN_PROCESSING error.
        handler->release();
    }
    _send_reply(req, reply);
}

void TransactionStreamLoadAction::handle(HttpRequest* req) {
    if (config::enable_stream_load_verbose_log) {
        LOG(INFO) << "transaction streaming load request, handle: " << req->debug_string();
    }

    ResourceHandler* handler = static_cast<ResourceHandler*>(req->handler_ctx());
    if (handler == nullptr) {
        return;
    }
    StreamLoadContext* ctx = handler->ctx();
    DCHECK(ctx != nullptr);
    ctx->last_active_ts = MonotonicNanos();

    if (!ctx->status.ok()) {
        if (ctx->need_rollback()) {
            (void)_transaction_mgr->_rollback_transaction(ctx);
        }
    }

    // Append buffer to the pipe on every http request finishing.
    // For CSV, it supports parsing in stream.
    // For JSON, now the buffer contains a complete json.
    if (ctx->buffer != nullptr && ctx->buffer->pos > 0) {
        ctx->buffer->flip_to_read();
        WARN_IF_ERROR(ctx->body_sink->append(std::move(ctx->buffer)),
                      "append MessageBodySink failed when handle TransactionStreamLoad");
        ctx->buffer = nullptr;
    }

    auto resp = _transaction_mgr->_build_reply(TXN_LOAD, ctx);
    _finish_and_reply(req, resp);
}

int TransactionStreamLoadAction::on_header(HttpRequest* req) {
    if (config::enable_stream_load_verbose_log) {
        LOG(INFO) << "transaction streaming load request, header: " << req->debug_string();
    }

    const auto& label = req->header(HTTP_LABEL_KEY);
    if (label.empty()) {
        _send_error_reply(req, Status::InvalidArgument(fmt::format("Invalid label {}", req->header(HTTP_LABEL_KEY))));
        return -1;
    }

    const auto& table_name = req->header(HTTP_TABLE_KEY);

    StreamLoadContext* ctx = nullptr;
    if (!req->header(HTTP_CHANNEL_ID).empty()) {
        int64_t channel_id = 0;
        // channel_id is narrowed to int for the channel lookup below.
        Status st = parse_int64_param(HTTP_CHANNEL_ID, req->header(HTTP_CHANNEL_ID), &channel_id, 0,
                                      std::numeric_limits<int>::max());
        if (!st.ok()) {
            _send_error_reply(req, st);
            return -1;
        }
        ctx = _exec_env->stream_context_mgr()->get_channel_context(label, table_name, static_cast<int>(channel_id));
    } else {
        ctx = _exec_env->stream_context_mgr()->get(label);
        if (ctx == nullptr) {
            ctx = _exec_env->stream_context_mgr()->get_channel_context(label, table_name, 0);
        }
    }
    if (ctx == nullptr) {
        _send_error_reply(req, Status::TransactionNotExists(fmt::format("Transaction with label {} not exists",
                                                                        req->header(HTTP_LABEL_KEY))));
        return -1;
    }
    DeferOp defer([&] {
        if (ctx->unref()) {
            delete ctx;
        }
    });

    if (ctx->db != req->header(HTTP_DB_KEY)) {
        _send_error_reply(req,
                          Status::InvalidArgument(fmt::format("Request database {} not equal transaction database {}",
                                                              req->header(HTTP_DB_KEY), ctx->db)));
        return -1;
    }

    if (ctx->table != req->header(HTTP_TABLE_KEY)) {
        _send_error_reply(req, Status::InvalidArgument(fmt::format("Request table {} not equal transaction table {}",
                                                                   req->header(HTTP_TABLE_KEY), ctx->table)));
        return -1;
    }

    Status lock_st = ctx->try_lock();
    if (!lock_st.ok()) {
        _send_error_reply(req, lock_st);
        return -1;
    }
    // referenced by the http request
    ctx->ref();
    req->set_handler_ctx(new ResourceHandler(ctx));
    ctx->last_active_ts = MonotonicNanos();
    ctx->received_data_cost_nanos = 0;
    ctx->receive_bytes = 0;

    LOG(INFO) << "new transaction load request." << ctx->brief() << ", tbl=" << ctx->table;

    auto st = _on_header(req, ctx);
    if (!st.ok()) {
        ctx->status = st;
        if (ctx->need_rollback()) {
            (void)_transaction_mgr->_rollback_transaction(ctx);
        }
        auto resp = _transaction_mgr->_build_reply(TXN_LOAD, ctx);
        _finish_and_reply(req, resp);
        return -1;
    }
    return 0;
}

Status TransactionStreamLoadAction::_on_header(HttpRequest* http_req, StreamLoadContext* ctx) {
    if (!ctx->status.ok()) {
        return Status::Aborted(fmt::format("current transaction is aborted"));
    }
    // check content length
    size_t max_body_bytes = config::streaming_load_max_mb * 1024 * 1024;
    if (!http_req->header(HttpHeaders::CONTENT_LENGTH).empty()) {
        int64_t body_bytes = 0;
        RETURN_IF_ERROR(parse_int64_param(HttpHeaders::CONTENT_LENGTH, http_req->header(HttpHeaders::CONTENT_LENGTH),
                                          &body_bytes, 0));
        ctx->body_bytes += body_bytes;
        if (ctx->body_bytes > max_body_bytes) {
            std::stringstream ss;
            ss << "body size " << ctx->body_bytes << " exceed limit: " << max_body_bytes << ", " << ctx->brief()
               << ". You can increase the limit by setting streaming_load_max_mb in be.conf.";
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        }
    } else {
#ifndef BE_TEST
        evhttp_connection_set_max_body_size(evhttp_request_get_connection(http_req->get_evhttp_request()),
                                            max_body_bytes);
#endif
    }
    // get format of this put
    if (http_req->header(HTTP_FORMAT_KEY).empty()) {
        if (ctx->is_channel_stream_load_context()) {
            if (ctx->format != TFileFormatType::FORMAT_CSV_PLAIN) {
                std::string err_msg =
                        "stream load context's format is not default format TFileFormatType::FORMAT_CSV_PLAIN";
                return Status::InternalError(err_msg);
            }
        } else {
            ctx->format = TFileFormatType::FORMAT_CSV_PLAIN;
        }
    } else {
        if (ctx->is_channel_stream_load_context() &&
            ctx->format != parse_stream_load_format(http_req->header(HTTP_FORMAT_KEY))) {
            std::string err_msg = "stream load context's format is not same as format from cur http header";
            return Status::InternalError(err_msg);
        }

        ctx->format = parse_stream_load_format(http_req->header(HTTP_FORMAT_KEY));
        if (ctx->format == TFileFormatType::FORMAT_UNKNOWN) {
            std::stringstream ss;
            ss << "unknown data format, format=" << http_req->header(HTTP_FORMAT_KEY);
            return Status::InternalError(ss.str());
        }

        if (ctx->format == TFileFormatType::FORMAT_JSON) {
            size_t max_body_bytes = config::streaming_load_max_batch_size_mb * 1024 * 1024;
            auto ignore_json_size = boost::iequals(http_req->header(HTTP_IGNORE_JSON_SIZE), "true");
            if (!ignore_json_size && ctx->body_bytes > max_body_bytes) {
                std::stringstream ss;
                ss << "The size of this batch exceed the max size [" << max_body_bytes << "]  of json type data "
                   << " data [ " << ctx->body_bytes
                   << " ]. Set ignore_json_size to skip the check, although it may lead huge memory consuming.";
                return Status::InternalError(ss.str());
            }
        }
    }

    return _exec_plan_fragment(http_req, ctx);
}

// Parses and checks the CSV format headers as StreamLoadAction does. The FE plans the CSV scan with them.
static Status parse_csv_format_headers(HttpRequest* http_req, TStreamLoadPutRequest* request) {
    if (!http_req->header(HTTP_SKIP_HEADER).empty()) {
        int64_t skip_header = 0;
        RETURN_IF_ERROR(parse_int64_param(HTTP_SKIP_HEADER, http_req->header(HTTP_SKIP_HEADER), &skip_header));
        if (skip_header < 0) {
            return Status::InvalidArgument("skip_header must be equal or greater than 0");
        }
        request->__set_skipHeader(skip_header);
    }
    if (!http_req->header(HTTP_TRIM_SPACE).empty()) {
        if (boost::iequals(http_req->header(HTTP_TRIM_SPACE), "false")) {
            request->__set_trimSpace(false);
        } else if (boost::iequals(http_req->header(HTTP_TRIM_SPACE), "true")) {
            request->__set_trimSpace(true);
        } else {
            return Status::InvalidArgument("Invalid trim space format. Must be bool type");
        }
    }
    if (!http_req->header(HTTP_ENCLOSE).empty()) {
        request->__set_enclose(http_req->header(HTTP_ENCLOSE)[0]);
    }
    if (!http_req->header(HTTP_ESCAPE).empty()) {
        request->__set_escape(http_req->header(HTTP_ESCAPE)[0]);
    }
    return Status::OK();
}

Status TransactionStreamLoadAction::_parse_request(HttpRequest* http_req, StreamLoadContext* ctx,
                                                   TStreamLoadPutRequest& request) {
    set_request_auth(&request, ctx->auth);
    request.db = ctx->db;
    request.tbl = ctx->table;
    request.txnId = ctx->txn_id;
    request.formatType = ctx->format;
    request.__set_loadId(ctx->id.to_thrift());
    request.fileType = TFileType::FILE_STREAM;
    request.__set_warehouse(ctx->warehouse);
    auto backend_id = get_backend_id();
    if (backend_id.has_value()) {
        request.__set_backend_id(backend_id.value());
    }

    if (!http_req->header(HTTP_COLUMNS).empty()) {
        request.__set_columns(http_req->header(HTTP_COLUMNS));
    }
    if (!http_req->header(HTTP_WHERE).empty()) {
        request.__set_where(http_req->header(HTTP_WHERE));
    }
    if (!http_req->header(HTTP_COLUMN_SEPARATOR).empty()) {
        request.__set_columnSeparator(http_req->header(HTTP_COLUMN_SEPARATOR));
    }
    if (!http_req->header(HTTP_ROW_DELIMITER).empty()) {
        request.__set_rowDelimiter(http_req->header(HTTP_ROW_DELIMITER));
    }
    // A load with a channel (a parallel or multi-table transaction) was planned by the FE from these same headers,
    // with the FE's own parsing (trim_space: 1 is true there), so they are left to that plan. For any other
    // transaction stream load this request is the plan request. All its load calls feed one data stream, so
    // skip_header skips the first rows of the transaction's data, counted across the calls, not of each call.
    if (!ctx->is_channel_stream_load_context()) {
        RETURN_IF_ERROR(parse_csv_format_headers(http_req, &request));
    }
    if (!http_req->header(HTTP_PARTITIONS).empty()) {
        request.__set_partitions(http_req->header(HTTP_PARTITIONS));
        request.__set_isTempPartition(false);
        if (!http_req->header(HTTP_TEMP_PARTITIONS).empty()) {
            return Status::InvalidArgument("Can not specify both partitions and temporary partitions");
        }
    }
    if (!http_req->header(HTTP_TEMP_PARTITIONS).empty()) {
        request.__set_partitions(http_req->header(HTTP_TEMP_PARTITIONS));
        request.__set_isTempPartition(true);
        if (!http_req->header(HTTP_PARTITIONS).empty()) {
            return Status::InvalidArgument("Can not specify both partitions and temporary partitions");
        }
    }
    if (!http_req->header(HTTP_NEGATIVE).empty() && http_req->header(HTTP_NEGATIVE) == "true") {
        request.__set_negative(true);
    } else {
        request.__set_negative(false);
    }
    if (!http_req->header(HTTP_STRICT_MODE).empty()) {
        if (boost::iequals(http_req->header(HTTP_STRICT_MODE), "false")) {
            request.__set_strictMode(false);
        } else if (boost::iequals(http_req->header(HTTP_STRICT_MODE), "true")) {
            request.__set_strictMode(true);
        } else {
            return Status::InvalidArgument("Invalid strict mode format. Must be bool type");
        }
    }
    if (!http_req->header(HTTP_TIMEZONE).empty()) {
        request.__set_timezone(http_req->header(HTTP_TIMEZONE));
    }
    if (!http_req->header(HTTP_LOAD_MEM_LIMIT).empty()) {
        int64_t load_mem_limit = 0;
        RETURN_IF_ERROR(parse_int64_param(HTTP_LOAD_MEM_LIMIT, http_req->header(HTTP_LOAD_MEM_LIMIT), &load_mem_limit));
        if (load_mem_limit < 0) {
            return Status::InvalidArgument("load_mem_limit must be equal or greater than 0");
        }
        request.__set_loadMemLimit(load_mem_limit);
    }
    if (!http_req->header(HTTP_JSONPATHS).empty()) {
        request.__set_jsonpaths(http_req->header(HTTP_JSONPATHS));
    }
    if (!http_req->header(HTTP_JSONROOT).empty()) {
        request.__set_json_root(http_req->header(HTTP_JSONROOT));
    }
    if (!http_req->header(HTTP_STRIP_OUTER_ARRAY).empty()) {
        if (boost::iequals(http_req->header(HTTP_STRIP_OUTER_ARRAY), "true")) {
            request.__set_strip_outer_array(true);
        } else {
            request.__set_strip_outer_array(false);
        }
    } else {
        request.__set_strip_outer_array(false);
    }
    if (!http_req->header(HTTP_ENVELOPE).empty()) {
        auto envelope_str = http_req->header(HTTP_ENVELOPE);
        if (boost::iequals(envelope_str, "debezium")) {
            request.__set_envelope(TEnvelopeType::DEBEZIUM);
        } else if (!boost::iequals(envelope_str, "none")) {
            return Status::InvalidArgument(fmt::format("Unknown envelope type: {}", envelope_str));
        }
    }
    // Match the regular stream load endpoint: accept "true"/"false" case-insensitively and
    // reject anything else. This endpoint used to compare the header byte-exactly against
    // "true", so "TRUE" (the casing the docs list as valid) or any other casing of true silently
    // degraded into a full upsert that overwrote every column the columns header did not list
    // with NULL or its default value.
    if (!http_req->header(HTTP_PARTIAL_UPDATE).empty()) {
        if (boost::iequals(http_req->header(HTTP_PARTIAL_UPDATE), "false")) {
            request.__set_partial_update(false);
        } else if (boost::iequals(http_req->header(HTTP_PARTIAL_UPDATE), "true")) {
            request.__set_partial_update(true);
        } else {
            return Status::InvalidArgument("Invalid partial update flag format. Must be bool type");
        }
    } else {
        request.__set_partial_update(false);
    }
    if (!http_req->header(HTTP_MERGE_CONDITION).empty()) {
        request.__set_merge_condition(http_req->header(HTTP_MERGE_CONDITION));
    }
    if (!http_req->header(HTTP_PARTIAL_UPDATE_MODE).empty()) {
        if (http_req->header(HTTP_PARTIAL_UPDATE_MODE) == "row") {
            request.__set_partial_update_mode(TPartialUpdateMode::type::ROW_MODE);
        } else if (http_req->header(HTTP_PARTIAL_UPDATE_MODE) == "auto") {
            request.__set_partial_update_mode(TPartialUpdateMode::type::AUTO_MODE);
        } else if (http_req->header(HTTP_PARTIAL_UPDATE_MODE) == "column") {
            request.__set_partial_update_mode(TPartialUpdateMode::type::COLUMN_UPSERT_MODE);
        } else if (http_req->header(HTTP_PARTIAL_UPDATE_MODE) == "flexible" ||
                   http_req->header(HTTP_PARTIAL_UPDATE_MODE) == "flexible_row") {
            // A channel context belongs to a load the FE plans itself: a transaction with channels, or one table
            // of a multi-table transaction. All of them share a txn_id while their scanners can run on different
            // nodes, and a flexible load needs a single scanner-side column-set dictionary per txn_id (see
            // FlexiblePartialUpdateRegistry). Refuse the token rather than ignore it: run as a plain partial
            // update of the union of the columns, the load would overwrite the columns a row omits with NULL.
            if (ctx->is_channel_stream_load_context()) {
                return Status::NotSupported(fmt::format(
                        "partial_update_mode={} is not supported by a transaction stream load with channels or a "
                        "multi-table transaction; use a transaction stream load without channels instead",
                        http_req->header(HTTP_PARTIAL_UPDATE_MODE)));
            }
            if (http_req->header(HTTP_PARTIAL_UPDATE_MODE) == "flexible") {
                return Status::NotSupported(
                        "partial_update_mode=flexible (flexible partial update in column mode) is not supported yet; "
                        "use partial_update_mode=flexible_row");
            }
            if (!config::enable_flexible_partial_update) {
                return Status::NotSupported(
                        "partial_update_mode=flexible_row requires enable_flexible_partial_update to be enabled on "
                        "the BE and the FE");
            }
            // Row mode plus the flexible bit, as on the stream load endpoint. Every load call of this transaction
            // feeds the plan and the scanner of the first call, so the column sets of all the calls land in one
            // dictionary.
            request.__set_partial_update_mode(TPartialUpdateMode::type::ROW_MODE);
            request.__set_flexible_partial_update(true);
        }
    }
    if (!http_req->header(HTTP_TRANSMISSION_COMPRESSION_TYPE).empty()) {
        request.__set_transmission_compression_type(http_req->header(HTTP_TRANSMISSION_COMPRESSION_TYPE));
    }
    if (!http_req->header(HTTP_LOAD_DOP).empty()) {
        int64_t parallel_request_num = 0;
        // load_dop is an i32 on the wire, so a wider value used to be truncated.
        RETURN_IF_ERROR(parse_int64_param(HTTP_LOAD_DOP, http_req->header(HTTP_LOAD_DOP), &parallel_request_num,
                                          std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()));
        request.__set_load_dop(static_cast<int32_t>(parallel_request_num));
    }
    // Parsed as on the streaming endpoint. The FE plans the load with this value, and without it the compute
    // nodes record none of the load's rejected rows.
    if (!http_req->header(HTTP_LOG_REJECTED_RECORD_NUM).empty()) {
        int64_t log_rejected_record_num = 0;
        RETURN_IF_ERROR(parse_int64_param(HTTP_LOG_REJECTED_RECORD_NUM, http_req->header(HTTP_LOG_REJECTED_RECORD_NUM),
                                          &log_rejected_record_num));
        if (log_rejected_record_num < -1) {
            return Status::InvalidArgument("log_rejected_record_num must be equal or greater than -1");
        }
        request.__set_log_rejected_record_num(log_rejected_record_num);
    }
    if (ctx->timeout_second != -1) {
        request.__set_timeout(ctx->timeout_second);
    }

    if (!http_req->header(HttpHeaders::CONTENT_ENCODING).empty() && !http_req->header(HTTP_COMPRESSION).empty()) {
        return Status::InvalidArgument("Only one of http header content-encoding and compression can be set");
    }

    if (!http_req->header(HttpHeaders::CONTENT_ENCODING).empty()) {
        request.__set_payload_compression_type(http_req->header(HttpHeaders::CONTENT_ENCODING));
    } else if (!http_req->header(HTTP_COMPRESSION).empty()) {
        request.__set_payload_compression_type(http_req->header(HTTP_COMPRESSION));
    }

    return Status::OK();
}

Status TransactionStreamLoadAction::_exec_plan_fragment(HttpRequest* http_req, StreamLoadContext* ctx) {
    TStreamLoadPutRequest request;
    RETURN_IF_ERROR(_parse_request(http_req, ctx, request));
    // Enforce request parameter consistency across multiple HTTP calls of the same transaction.
    // A streaming load may arrive in several requests (e.g., chunked uploads). We cache the first
    // TStreamLoadPutRequest in ctx->request and require subsequent requests to be identical
    // (headers like columns, format, separators, partitions, etc.). This prevents parameter drift
    // that could lead to undefined behavior or loading into an unexpected schema.
    // Note: For channel stream load, this check still applies; planning is skipped later.
    if (ctx->request.db != "") {
        if (ctx->request != request) {
            return Status::InternalError("load request not equal last.");
        }
    } else {
        ctx->request = request;
    }
    if (ctx->is_channel_stream_load_context()) {
        // Channel stream load is planned elsewhere; here we only validate request equality above
        // and return. The data path will proceed without re-planning.
        return Status::OK();
    }
    // setup stream pipe
    auto pipe = _exec_env->load_stream_mgr()->get(ctx->id);
    if (pipe == nullptr) {
        auto pipe = std::make_shared<StreamLoadPipe>();
        RETURN_IF_ERROR(_exec_env->load_stream_mgr()->put(ctx->id, pipe));
        ctx->body_sink = pipe;
    } else {
        return Status::OK();
    }

    int32_t rpc_timeout_ms = ctx->calc_put_and_commit_rpc_timeout_ms();
    request.__set_thrift_rpc_timeout_ms(rpc_timeout_ms);
    TEST_SYNC_POINT_CALLBACK("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout", &request);
    // plan this load
    auto master_addr = get_master_address();
#ifndef BE_TEST
    if (!http_req->header(HTTP_MAX_FILTER_RATIO).empty()) {
        ctx->max_filter_ratio = strtod(http_req->header(HTTP_MAX_FILTER_RATIO).c_str(), nullptr);
    }

    int64_t stream_load_put_start_time = MonotonicNanos();
    RETURN_IF_ERROR(ThriftRpcHelper::rpc<FrontendServiceClient>(
            master_addr.hostname, master_addr.port,
            [&request, ctx](FrontendServiceConnection& client) { client->streamLoadPut(ctx->put_result, request); },
            rpc_timeout_ms));
    ctx->stream_load_put_cost_nanos = MonotonicNanos() - stream_load_put_start_time;
    ctx->timeout_second = ctx->put_result.params.query_options.query_timeout;
    ctx->request.__set_timeout(ctx->timeout_second);
#else
    ctx->put_result = k_stream_load_put_result;
#endif
    Status plan_status(ctx->put_result.status);
    if (!plan_status.ok()) {
        LOG(WARNING) << "plan streaming load failed. errmsg=" << plan_status.message() << " " << ctx->brief();
        return plan_status;
    }
<<<<<<< HEAD
=======
    RETURN_IF_ERROR(check_planned_as_flexible_partial_update(request, ctx->put_result.params));
    // Same as the streaming path: the FE's answer is what is reported, not our header parsing.
    ctx->fill_default_on_absent_key =
            ctx->put_result.__isset.fill_default_on_absent_key && ctx->put_result.fill_default_on_absent_key;
>>>>>>> 2d3d031cc4b... [Enhancement][RB-101] Support flexible partial update on transaction stream load without channels (#71016)
    VLOG(3) << "params is " << thrift_plan_debug_string(ctx->put_result.params);

    if (!http_req->header(HTTP_EXEC_MEM_LIMIT).empty()) {
        int64_t exec_mem_limit = 0;
        RETURN_IF_ERROR(parse_int64_param(HTTP_EXEC_MEM_LIMIT, http_req->header(HTTP_EXEC_MEM_LIMIT), &exec_mem_limit));
        if (exec_mem_limit <= 0) {
            return Status::InvalidArgument("exec_mem_limit must be greater than 0");
        }
        ctx->put_result.params.query_options.mem_limit = exec_mem_limit;
    }
    request.__set_warehouse(ctx->warehouse);

    // check reuse
    return _stream_load_orchestrator->execute_plan_fragment(ctx);
}

void TransactionStreamLoadAction::on_chunk_data(HttpRequest* req) {
    ResourceHandler* handler = static_cast<ResourceHandler*>(req->handler_ctx());
    if (handler == nullptr) {
        return;
    }
    StreamLoadContext* ctx = handler->ctx();
    DCHECK(ctx != nullptr);

    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(ctx->instance_mem_tracker.get());

    struct evhttp_request* ev_req = req->get_evhttp_request();
    auto evbuf = evhttp_request_get_input_buffer(ev_req);

    int64_t start_read_data_time = MonotonicNanos();

    size_t len = 0;
    while ((len = evbuffer_get_length(evbuf)) > 0) {
        if (ctx->buffer == nullptr) {
            // Initialize buffer.
            ASSIGN_OR_SET_STATUS_AND_RETURN_IF_ERROR(
                    ctx->status, ctx->buffer,
                    ByteBuffer::allocate_with_tracker(ctx->format == TFileFormatType::FORMAT_JSON
                                                              ? std::max(len, ctx->kDefaultBufferSize)
                                                              : len));

        } else if (ctx->buffer->remaining() < len) {
            if (ctx->format == TFileFormatType::FORMAT_JSON) {
                // For json format, we need build a complete json before we push the buffer to the pipe.
                // buffer capacity is not enough, so we try to expand the buffer.
                auto data_sz = ctx->buffer->pos + len;
                if (data_sz >= ctx->kJSONMaxBufferSize) {
                    auto err_msg = fmt::format("payload size [{}] of single write beyond the JSON payload limit [{}]",
                                               data_sz, ctx->kJSONMaxBufferSize);
                    LOG(WARNING) << err_msg;
                    ctx->status = Status::MemoryLimitExceeded(err_msg);
                    return;
                }
                ASSIGN_OR_SET_STATUS_AND_RETURN_IF_ERROR(
                        ctx->status, ByteBufferPtr buf,
                        ByteBuffer::allocate_with_tracker(BitUtil::RoundUpToPowerOfTwo(data_sz)));
                buf->put_bytes(ctx->buffer->ptr, ctx->buffer->pos);
                std::swap(buf, ctx->buffer);

            } else {
                // For non-json format, we could push buffer to the body_sink in streaming mode.
                // buffer capacity is not enough, so we push the buffer to the pipe and allocate new one.
                ctx->buffer->flip_to_read();
                auto st = ctx->body_sink->append(std::move(ctx->buffer));
                if (!st.ok()) {
                    LOG(WARNING) << "append body content failed. errmsg=" << st << " context=" << ctx->brief();
                    ctx->status = st;
                    return;
                }

                ASSIGN_OR_SET_STATUS_AND_RETURN_IF_ERROR(
                        ctx->status, ctx->buffer,
                        ByteBuffer::allocate_with_tracker(std::max(len, ctx->kDefaultBufferSize)));
            }
        }

        int remove_bytes;
        {
            // The memory is applied for in http server thread,
            // so the release of this memory must be recorded in ProcessMemTracker
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);
            remove_bytes = evbuffer_remove(evbuf, ctx->buffer->ptr + ctx->buffer->pos, ctx->buffer->remaining());
        }
        ctx->buffer->pos += remove_bytes;
        ctx->receive_bytes += remove_bytes;
        ctx->total_receive_bytes += remove_bytes;
    }
    ctx->last_active_ts = MonotonicNanos();
    ctx->received_data_cost_nanos += ctx->last_active_ts - start_read_data_time;
    ctx->total_received_data_cost_nanos += ctx->last_active_ts - start_read_data_time;
    VLOG(1) << "Receive http chunk, " << ctx->brief() << ", total expected bytes: " << ctx->body_bytes
            << ", total received bytes: " << ctx->total_receive_bytes;
}

void TransactionStreamLoadAction::free_handler_ctx(void* param) {
    ResourceHandler* handler = static_cast<ResourceHandler*>(param);
    if (handler == nullptr) {
        return;
    }
    delete handler;
}

} // namespace starrocks
