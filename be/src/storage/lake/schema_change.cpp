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

#include "storage/lake/schema_change.h"

#include <thrift/protocol/TDebugProtocol.h>

#include <memory>

#include "base/testutil/sync_point.h"
#include "column/chunk_factory.h"
#include "column/chunk_schema_helper.h"
#include "common/config_exec_fwd.h"
#include "common/config_storage_fwd.h"
#include "exprs/expr_factory.h"
#include "gutil/strings/substitute.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/lake/add_index_schema_change.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/join_path.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/metadata_util.h"
#include "storage/schema_change_utils.h"
#include "storage/storage_engine.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_index.h"
#include "storage/tablet_reader_params.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/flat_json_config.h"

namespace starrocks::lake {

struct SchemaChangeParams {
    VersionedTablet base_tablet;
    // Schema from FE catalog for reading data from base tablet.
    // In Fast Schema Evolution v2, this may be newer than base_tablet.get_schema() (which comes from tablet metadata).
    // Must use this schema to read data, otherwise correctness issues may occur.
    TabletSchemaCSPtr base_tablet_read_schema = nullptr;
    VersionedTablet new_tablet;
    int64_t txn_id;
    MaterializedViewParamMap materialized_params_map;
    std::unique_ptr<TExpr> where_expr;
    bool sc_sorting = false;
    bool sc_directly = false;
    std::unique_ptr<ChunkChanger> chunk_changer = nullptr;

    // materialzied view parameters
    DescriptorTbl* desc_tbl = nullptr;
};

class SchemaChange {
public:
    explicit SchemaChange(TabletManager* tablet_manager, int64_t txn_id)
            : _tablet_manager(tablet_manager), _txn_id(txn_id) {}

    virtual ~SchemaChange() = default;

    virtual Status init() = 0;
    virtual Status process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) = 0;

protected:
    TabletManager* _tablet_manager;
    int64_t _txn_id;
};

class LinkedSchemaChange final : public SchemaChange {
public:
    explicit LinkedSchemaChange(TabletManager* tablet_manager, int64_t txn_id) : SchemaChange(tablet_manager, txn_id) {}
    ~LinkedSchemaChange() override = default;

    DISALLOW_COPY_AND_MOVE(LinkedSchemaChange);

    Status init() override { return Status::OK(); }
    Status process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) override;
};

class ConvertedSchemaChange : public SchemaChange {
public:
    // Constructs a schema change procedure that converts data from base tablet to new tablet.
    //
    // @param base_tablet_read_schema Schema from FE catalog for reading data from base tablet.
    // @param chunk_changer Caller must ensure chunk_changer is not nullptr and outlives this object.
    explicit ConvertedSchemaChange(TabletManager* tablet_manager, int64_t txn_id, VersionedTablet base_tablet,
                                   TabletSchemaCSPtr base_tablet_read_schema, VersionedTablet new_tablet,
                                   ChunkChanger* chunk_changer)
            : SchemaChange(tablet_manager, txn_id),
              _base_tablet(std::move(base_tablet)),
              _base_tablet_read_schema(std::move(base_tablet_read_schema)),
              _new_tablet(std::move(new_tablet)),
              _chunk_changer(chunk_changer) {
        CHECK(_chunk_changer != nullptr);
    }

    ~ConvertedSchemaChange() override = default;

    Status init() override;

protected:
    // The table's flat_json.* settings for the rewritten segments, taken from the BASE tablet's
    // version-pinned metadata. Not from the new tablet: a shadow tablet created before FE put
    // flat_json_config in its create request has none, and reading it would leave the rewrite on the
    // be.conf globals. Both tablets belong to the same table, so the config is the same. This mirrors
    // the shared-nothing schema change (be/src/storage/schema_change.cpp). nullptr when the table
    // sets no flat_json.* property, in which case the writer follows the globals.
    std::shared_ptr<FlatJsonConfig> base_flat_json_config() const;

    VersionedTablet _base_tablet;
    // Schema from FE catalog for reading data from base tablet.
    // In Fast Schema Evolution v2, this may be newer than base_tablet.get_schema().
    TabletSchemaCSPtr _base_tablet_read_schema;
    VersionedTablet _new_tablet;
    ChunkChanger* _chunk_changer = nullptr;

    TabletReaderParams _read_params;
    std::shared_ptr<const TabletSchema> _new_tablet_schema;
    Schema _base_schema;
    Schema _new_schema;
    ChunkPtr _base_chunk;
    ChunkPtr _new_chunk;
    std::vector<size_t> _char_field_indexes;
    std::unique_ptr<MemPool> _mem_pool;
    int64_t _next_rowset_id = 1; // Same as the value used in `lake::TabletManager::create_tablet()`
};

class DirectSchemaChange final : public ConvertedSchemaChange {
public:
    // Constructs a direct schema change procedure that converts data without sorting.
    //
    // @param base_tablet_read_schema Schema from FE catalog for reading data from base tablet.
    explicit DirectSchemaChange(TabletManager* tablet_manager, int64_t txn_id, VersionedTablet base_tablet,
                                TabletSchemaCSPtr base_tablet_read_schema, VersionedTablet new_tablet,
                                ChunkChanger* chunk_changer)
            : ConvertedSchemaChange(tablet_manager, txn_id, std::move(base_tablet), std::move(base_tablet_read_schema),
                                    std::move(new_tablet), chunk_changer) {}

    ~DirectSchemaChange() override = default;

    DISALLOW_COPY_AND_MOVE(DirectSchemaChange);

    Status process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) override;
};

class SortedSchemaChange final : public ConvertedSchemaChange {
public:
    // Constructs a sorted schema change procedure that converts and sorts data.
    //
    // @param base_tablet_read_schema Schema from FE catalog for reading data from base tablet.
    // @param memory_limitation Maximum memory limit in bytes for the sorting operation.
    explicit SortedSchemaChange(TabletManager* tablet_manager, int64_t txn_id, VersionedTablet base_tablet,
                                TabletSchemaCSPtr base_tablet_read_schema, VersionedTablet new_tablet,
                                ChunkChanger* chunk_changer, size_t memory_limitation)
            : ConvertedSchemaChange(tablet_manager, txn_id, std::move(base_tablet), std::move(base_tablet_read_schema),
                                    std::move(new_tablet), chunk_changer),
              _memory_limitation(memory_limitation) {}

    ~SortedSchemaChange() override = default;

    DISALLOW_COPY_AND_MOVE(SortedSchemaChange);

    Status init() override;
    Status process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) override;

private:
    size_t _memory_limitation = 0;
    size_t _max_buffer_size = 0;
    std::unique_ptr<std::vector<uint32_t>> _selective;
};

Status LinkedSchemaChange::process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) {
    new_rowset_metadata->CopyFrom(rowset->metadata());
    // Linked SC reuses the source segments, so it inherits the source uid; mint one
    // only if the source predates the uid feature (set-if-absent).
    tablet_reshard_helper::ensure_rowset_uid(new_rowset_metadata);
    return Status::OK();
}

std::shared_ptr<FlatJsonConfig> ConvertedSchemaChange::base_flat_json_config() const {
    const auto& metadata = _base_tablet.metadata();
    if (metadata == nullptr || !metadata->has_flat_json_config()) {
        return nullptr;
    }
    auto flat_json_config = std::make_shared<FlatJsonConfig>();
    flat_json_config->update(metadata->flat_json_config());
    return flat_json_config;
}

Status ConvertedSchemaChange::init() {
    _read_params.reader_type = ReaderType::READER_ALTER_TABLE;
    _read_params.skip_aggregation = false;
    _read_params.chunk_size = config::vector_chunk_size;
    _read_params.use_page_cache = false;
    // not fill data cache
    _read_params.lake_io_opts.fill_data_cache = false;
    _read_params.sorted_by_keys_per_tablet = true;

    // Convert tablet schema to chunk reading schema using selected column indexes.
    _base_schema = ChunkHelper::convert_schema(_base_tablet_read_schema, _chunk_changer->get_selected_column_indexes());
    _new_tablet_schema = _new_tablet.get_schema();
    _new_schema = ChunkHelper::convert_schema(_new_tablet_schema);

    _base_chunk = ChunkFactory::new_chunk(_base_schema, config::vector_chunk_size);
    _new_chunk = ChunkFactory::new_chunk(_new_schema, config::vector_chunk_size);

    _char_field_indexes = ChunkSchemaHelper::get_char_field_indexes(_new_schema);
    _mem_pool = std::make_unique<MemPool>();
    return Status::OK();
}

Status DirectSchemaChange::process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) {
    // Create reader using FE catalog schema (base_tablet_read_schema) to ensure correct data reading
    // in Fast Schema Evolution v2 scenarios.
    auto reader = std::make_unique<TabletReader>(_base_tablet.tablet_manager(), _base_tablet.metadata(), _base_schema,
                                                 std::vector<RowsetPtr>{rowset}, _base_tablet_read_schema);
    RETURN_IF_ERROR(reader->prepare());
    RETURN_IF_ERROR(reader->open(_read_params));

    // create writer
    ASSIGN_OR_RETURN(auto writer, _new_tablet.new_writer(kHorizontal, _txn_id));
    // This conversion writer only ever processes the table's EXISTING data — the snapshot being
    // rewritten into the ALTER's shadow tablet (_new_tablet) — never live/new writes, which go
    // through their own load writers. So we unconditionally build the vector index inline here:
    // existing data is fully indexed during the ALTER regardless of index_build_mode (async only
    // governs live writes). Data imported AFTER the ALTER still follows async mode and is built by
    // the VectorIndexBuildScheduler. The FE stamps the shadow tablets' vibv=V_snap to mark this
    // inline-built existing data as done so the scheduler does not rebuild it.
    // No-op when the new schema has no async vector index (general_tablet_writer gates the flag on
    // has_async_vector_index, and sync/no vector index already builds inline). Also a no-op for PK
    // tablet writers, which ignore this flag and always build the vector index inline.
    writer->force_set_build_vector_index_inline();
    if (auto flat_json_config = base_flat_json_config(); flat_json_config != nullptr) {
        writer->set_flat_json_config(std::move(flat_json_config));
    }
    RETURN_IF_ERROR(writer->open());
    DeferOp defer([&]() { writer->close(); });

    // convert
    while (true) {
        if (UNLIKELY(StorageEngine::instance()->bg_worker_stopped())) {
            return Status::InternalError("bg_worker_stopped");
        }
#ifndef BE_TEST
        RETURN_IF_ERROR(CurrentThread::mem_tracker()->check_mem_limit("DirectSchemaChange"));
#endif

        _base_chunk->reset();
        _new_chunk->reset();
        _mem_pool->clear();

        if (auto st = reader->get_next(_base_chunk.get()); st.is_end_of_file()) {
            break;
        } else if (!st.ok()) {
            return st;
        }

        if (!_chunk_changer->change_chunk_v2(_base_chunk, _new_chunk, _base_schema, _new_schema, _mem_pool.get())) {
            return Status::InternalError("failed to convert chunk data");
        }

        if (auto st = _chunk_changer->fill_generated_columns(_new_chunk); !st.ok()) {
            std::stringstream ss;
            ss << "fill generated columns failed: " << st.message();
            return Status::InternalError(ss.str());
        }

        ChunkHelper::padding_char_columns(_char_field_indexes, _new_schema, _new_tablet_schema, _new_chunk.get());
        RETURN_IF_ERROR(writer->write(*_new_chunk));
    }

    RETURN_IF_ERROR(writer->finish());

    // update new rowset meta
    for (const auto& f : writer->segments()) {
        uint32_t segment_idx = new_rowset_metadata->segment_metas_size();
        f.to_proto(segment_idx, new_rowset_metadata->add_segment_metas());
    }

    new_rowset_metadata->set_id(_next_rowset_id);
    new_rowset_metadata->set_num_rows(writer->num_rows());
    new_rowset_metadata->set_data_size(writer->data_size());
    new_rowset_metadata->set_overlapped(rowset->is_overlapped());
    // Fresh uid: a converted (rewritten) rowset is new data, distinct from its base.
    tablet_reshard_helper::set_rowset_uid(new_rowset_metadata);
    _next_rowset_id += get_rowset_id_step(*new_rowset_metadata);
    return Status::OK();
}

Status SortedSchemaChange::init() {
    RETURN_IF_ERROR(ConvertedSchemaChange::init());

    // memtable max buffer size set default 80% of memory limit so that it will do _merge() if reach limit
    // set max memtable size to 4G since some column has limit size, it will make invalid data
    _max_buffer_size = std::min<size_t>(
            4294967296, static_cast<size_t>(_memory_limitation * config::memory_ratio_for_sorting_schema_change));

    _selective = std::make_unique<std::vector<uint32_t>>();
    _selective->resize(config::vector_chunk_size);
    for (uint32_t i = 0; i < config::vector_chunk_size; i++) {
        (*_selective)[i] = i;
    }
    return Status::OK();
}

Status SortedSchemaChange::process(RowsetPtr rowset, RowsetMetadata* new_rowset_metadata) {
    // Create reader using FE catalog schema (base_tablet_read_schema) to ensure correct data reading
    // in Fast Schema Evolution v2 scenarios.
    auto reader = std::make_unique<TabletReader>(_base_tablet.tablet_manager(), _base_tablet.metadata(), _base_schema,
                                                 std::vector<RowsetPtr>{rowset}, _base_tablet_read_schema);
    RETURN_IF_ERROR(reader->prepare());
    RETURN_IF_ERROR(reader->open(_read_params));

    // Pass the new tablet schema directly so DeltaWriter does not consult TableSchemaService.
    // The schema-service lookup is keyed by (db_id, table_id, schema_id) and falls back to an
    // FE RPC; without catalog ids on the alter task the RPC goes out with zeros and FE replies
    // "Table not exist". The schema-change task already holds the exact schema, so we sidestep
    // the lookup entirely.
    ASSIGN_OR_RETURN(auto writer, DeltaWriterBuilder()
                                          .set_tablet_manager(_tablet_manager)
                                          .set_tablet_id(_new_tablet.id())
                                          .set_txn_id(_txn_id)
                                          .set_max_buffer_size(_max_buffer_size)
                                          .set_mem_tracker(CurrentThread::mem_tracker())
                                          .set_schema_id(_new_tablet_schema->id())
                                          .set_tablet_schema(_new_tablet_schema)
                                          // _new_tablet is the ALTER's shadow tablet and this writer only ever
                                          // converts the table's EXISTING data. Force inline .vi build so an
                                          // async-mode table's existing rows are fully indexed within the ALTER
                                          // (same invariant as DirectSchemaChange); new writes still go async.
                                          .set_force_build_vector_index_inline(true)
                                          .set_flat_json_config(base_flat_json_config())
                                          // The reader returns each primary key once, so the spill leaves no
                                          // outdated row in a segment that a publish would have to delete.
                                          .set_allow_separate_sort_key_spill(true)
                                          .build());
    RETURN_IF_ERROR(writer->open());
    DeferOp defer([&]() { writer->close(); });

    // convert
    while (true) {
        if (UNLIKELY(StorageEngine::instance()->bg_worker_stopped())) {
            return Status::InternalError("bg_worker_stopped");
        }
#ifndef BE_TEST
        auto cur_usage = CurrentThread::mem_tracker()->consumption();
        // we check memory usage exceeds 90% since tablet reader use some memory
        // it will return fail if memory is exhausted
        if (cur_usage > CurrentThread::mem_tracker()->limit() * 0.9) {
            RETURN_IF_ERROR_WITH_WARN(writer->flush(), "failed to flush writer.");
            VLOG(2) << "SortedSchemaChange memory usage: " << cur_usage << " after writer flush "
                    << CurrentThread::mem_tracker()->consumption();
        }
#endif

        _base_chunk->reset();
        _new_chunk->reset();
        _mem_pool->clear();

        if (auto st = reader->get_next(_base_chunk.get()); st.is_end_of_file()) {
            break;
        } else if (!st.ok()) {
            return st;
        }

        if (!_chunk_changer->change_chunk_v2(_base_chunk, _new_chunk, _base_schema, _new_schema, _mem_pool.get())) {
            return Status::InternalError("failed to convert chunk data");
        }

        if (auto st = _chunk_changer->fill_generated_columns(_new_chunk); !st.ok()) {
            std::stringstream ss;
            ss << "fill generated columns failed: " << st.message();
            return Status::InternalError(ss.str());
        }

        ChunkHelper::padding_char_columns(_char_field_indexes, _new_schema, _new_tablet_schema, _new_chunk.get());
        RETURN_IF_ERROR(writer->write(*_new_chunk, _selective->data(), _new_chunk->num_rows()));
    }

    RETURN_IF_ERROR(writer->finish());

    for (const auto& f : writer->segments()) {
        uint32_t segment_idx = new_rowset_metadata->segment_metas_size();
        f.to_proto(segment_idx, new_rowset_metadata->add_segment_metas());
    }

    new_rowset_metadata->set_id(_next_rowset_id);
    new_rowset_metadata->set_num_rows(writer->num_rows());
    new_rowset_metadata->set_data_size(writer->data_size());
    // TODO: support writer final merge
    new_rowset_metadata->set_overlapped(true);
    // Fresh uid: a converted (rewritten) rowset is new data, distinct from its base.
    tablet_reshard_helper::set_rowset_uid(new_rowset_metadata);
    _next_rowset_id += get_rowset_id_step(*new_rowset_metadata);
    return Status::OK();
}

Status SchemaChangeHandler::process_alter_tablet(const TAlterTabletReqV2& request) {
    LOG(INFO) << "begin to alter tablet. base tablet: " << request.base_tablet_id
              << ", new tablet: " << request.new_tablet_id << ", alter version: " << request.alter_version;

    MonotonicStopWatch timer;
    timer.start();
    // Fast-path dispatch for ADD/DROP INDEX (lake-only). FE classifies these
    // ahead of time and sets only_add_index / only_drop_index in the request.
    // BE-side validation failures here propagate as errors (NOT fallback to
    // do_process_alter_tablet) — the fast-path request shape (same tablet
    // for base/new, no schema diff) is incompatible with the legacy rewrite
    // path and would silently double the row count.
    //
    // Guard against buggy callers setting both ADD and DROP flags on the
    // same request. FE never does this, but silently preferring add over
    // drop would hide the misuse; fail fast instead.
    if (request.__isset.only_add_index && request.only_add_index && request.__isset.only_drop_index &&
        request.only_drop_index) {
        return Status::InvalidArgument(
                "both only_add_index and only_drop_index are set on the same AlterTablet request");
    }
    Status status;
    if (request.__isset.only_add_index && request.only_add_index) {
        status = do_process_add_index_only(request);
    } else if (request.__isset.only_drop_index && request.only_drop_index) {
        status = do_process_drop_index_only(request);
    } else {
        status = do_process_alter_tablet(request);
    }
    LOG(INFO) << "finish alter tablet. status: " << status.to_string()
              << ", duration: " << timer.elapsed_time() / 1000000 << " ms"
              << ", peak_mem_usage: " << CurrentThread::mem_tracker()->peak_consumption() << " bytes";
    return status;
}

// Resolve the schema that an alter request must treat as authoritative.
//
// Under fast schema evolution v2 the FE catalog schema can be NEWER than the one
// in tablet metadata: ADD COLUMN there only updates the FE catalog, and tablet
// metadata catches up lazily, on the next write whose schema_key names a newer
// schema. A table that is not being written to can sit in that state
// indefinitely. FE therefore attaches its catalog schema to the alter request as
// base_tablet_read_schema; prefer it, and fall back to tablet metadata only for
// a request that carries none (pre-FSE-v2 FE).
//
// Resolution goes through the by-id schema cache so repeated alters against the
// same catalog schema share one TabletSchema instance.
static StatusOr<TabletSchemaPtr> resolve_authoritative_schema(TabletManager* tablet_manager,
                                                              const TAlterTabletReqV2& request,
                                                              const VersionedTablet& base_tablet) {
    if (!request.__isset.base_tablet_read_schema) {
        auto schema = base_tablet.get_schema();
        if (schema == nullptr) {
            return Status::InternalError("tablet has null schema and request carries no base_tablet_read_schema");
        }
        return schema;
    }
    if (auto cached = tablet_manager->get_cached_schema(request.base_tablet_read_schema.id); cached != nullptr) {
        return cached;
    }
    TabletSchemaPB schema_pb;
    RETURN_IF_ERROR(convert_t_schema_to_pb_schema(request.base_tablet_read_schema, &schema_pb));
    auto schema = TabletSchema::create(schema_pb);
    tablet_manager->cache_schema(schema);
    return schema;
}

Status SchemaChangeHandler::do_process_alter_tablet(const TAlterTabletReqV2& request) {
    // get base tablet and new tablet
    const auto alter_version = request.alter_version;
    ASSIGN_OR_RETURN(auto base_tablet, _tablet_manager->get_tablet(request.base_tablet_id, alter_version));
    ASSIGN_OR_RETURN(auto new_tablet, _tablet_manager->get_tablet(request.new_tablet_id, 1));

    // Determine the schema to use for reading data from base tablet: the FE
    // catalog schema when the request carries one, else tablet metadata.
    ASSIGN_OR_RETURN(TabletSchemaCSPtr base_tablet_read_schema,
                     resolve_authoritative_schema(_tablet_manager, request, base_tablet));
    auto new_schema = new_tablet.get_schema();
    auto has_delete_predicates = base_tablet.has_delete_predicates();

    std::vector<std::string> base_table_columns;
    if (!request.base_table_column_names.empty()) {
        base_table_columns = request.base_table_column_names;
    } else {
        base_table_columns.reserve(base_tablet_read_schema->columns().size());
        for (const auto& column : base_tablet_read_schema->columns()) {
            base_table_columns.emplace_back(column.name());
        }
    }

    // parse request and create schema change params
    SchemaChangeParams sc_params;
    sc_params.base_tablet = base_tablet;
    sc_params.base_tablet_read_schema = base_tablet_read_schema;
    sc_params.new_tablet = new_tablet;
    sc_params.chunk_changer = std::make_unique<ChunkChanger>(base_tablet_read_schema, new_schema, base_table_columns,
                                                             request.alter_job_type);
    sc_params.txn_id = request.txn_id;

    auto* chunk_changer = sc_params.chunk_changer.get();
    if (request.alter_job_type == TAlterJobType::ROLLUP) {
        if (!request.__isset.query_options || !request.__isset.query_globals) {
            return Status::InternalError("change materialized view but query_options/query_globals is not set");
        }
        chunk_changer->init_runtime_state(request.query_options, request.query_globals, _exec_env);

        RuntimeState* runtime_state = chunk_changer->get_runtime_state();
        RETURN_IF_ERROR(DescriptorTbl::create(runtime_state, chunk_changer->get_object_pool(), request.desc_tbl,
                                              &sc_params.desc_tbl, runtime_state->chunk_size()));
        chunk_changer->set_query_slots(sc_params.desc_tbl);
    }

    // generated column index in new schema
    std::unordered_set<int> generated_column_idxs;
    if (request.materialized_column_req.mc_exprs.size() != 0) {
        for (const auto& it : request.materialized_column_req.mc_exprs) {
            generated_column_idxs.insert(it.first);
        }
    }

    SchemaChangeUtils::init_materialized_params(request, &sc_params.materialized_params_map, sc_params.where_expr);
    RETURN_IF_ERROR(SchemaChangeUtils::parse_request(base_tablet_read_schema, new_schema, sc_params.chunk_changer.get(),
                                                     sc_params.materialized_params_map, sc_params.where_expr,
                                                     has_delete_predicates, &sc_params.sc_sorting,
                                                     &sc_params.sc_directly, &generated_column_idxs));

    if (request.__isset.materialized_column_req && request.materialized_column_req.mc_exprs.size() != 0) {
        // Generated columns require rewriting the data, with sorting when requested.
        sc_params.sc_directly = !sc_params.sc_sorting;

        chunk_changer->init_runtime_state(request.materialized_column_req.query_options,
                                          request.materialized_column_req.query_globals, _exec_env);

        for (const auto& it : request.materialized_column_req.mc_exprs) {
            ExprContext* ctx = nullptr;
            RETURN_IF_ERROR(ExprFactory::create_expr_tree(chunk_changer->get_object_pool(), it.second, &ctx,
                                                          chunk_changer->get_runtime_state()));
            RETURN_IF_ERROR(ctx->prepare(chunk_changer->get_runtime_state()));
            RETURN_IF_ERROR(ctx->open(chunk_changer->get_runtime_state()));

            chunk_changer->get_gc_exprs()->insert({it.first, ctx});
        }
    }

    // create txn log
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(new_tablet.id());
    txn_log->set_txn_id(request.txn_id);
    auto op_schema_change = txn_log->mutable_op_schema_change();
    op_schema_change->set_alter_version(alter_version);
    // convert historical rowsets
    RETURN_IF_ERROR(convert_historical_rowsets(sc_params, op_schema_change));

    // write txn log
    RETURN_IF_ERROR(new_tablet.tablet_manager()->put_txn_log(std::move(txn_log)));
    return Status::OK();
}

Status SchemaChangeHandler::process_update_tablet_meta(const TUpdateTabletMetaInfoReq& request) {
    if (!request.__isset.txn_id) {
        LOG(WARNING) << "txn_id not set in request";
        return Status::InternalError("txn_id not set in request");
    }
    int64_t txn_id = request.txn_id;

    for (const auto& tablet_meta_info : request.tabletMetaInfos) {
        RETURN_IF_ERROR(do_process_update_tablet_meta(tablet_meta_info, txn_id));
    }

    return Status::OK();
}

Status SchemaChangeHandler::do_process_update_tablet_meta(const TTabletMetaInfo& tablet_meta_info, int64_t txn_id) {
    auto timer = MonotonicStopWatch{};
    timer.start();
    if (tablet_meta_info.__isset.tablet_range) {
        // A populated range carries raw user boundary values; do not log them, and do not copy the whole
        // message just to redact them (that would duplicate a possibly-oversized range before the caps in
        // convert_t_range_to_pb_range run). Log the tablet id, the accompanying schema, and the per-bound
        // arity only.
        const int lower_arity = tablet_meta_info.tablet_range.__isset.lower_bound
                                        ? static_cast<int>(tablet_meta_info.tablet_range.lower_bound.values.size())
                                        : -1;
        const int upper_arity = tablet_meta_info.tablet_range.__isset.upper_bound
                                        ? static_cast<int>(tablet_meta_info.tablet_range.upper_bound.values.size())
                                        : -1;
        LOG(INFO) << "Updating tablet metadata (with range): tablet_id: " << tablet_meta_info.tablet_id
                  << ", tablet_schema: "
                  << (tablet_meta_info.__isset.tablet_schema ? ThriftDebugString(tablet_meta_info.tablet_schema)
                                                             : "<none>")
                  << ", range lower arity: " << lower_arity << ", range upper arity: " << upper_arity;
    } else {
        LOG(INFO) << "Updating tablet metadata: " << ThriftDebugString(tablet_meta_info);
    }

    auto tablet_id = tablet_meta_info.tablet_id;
    ASSIGN_OR_RETURN(auto tablet, _tablet_manager->get_tablet(tablet_id));

    // create txn log
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(tablet_id);
    txn_log->set_txn_id(txn_id);
    auto op_alter_metadata = txn_log->mutable_op_alter_metadata();
    auto metadata_update_info = op_alter_metadata->add_metadata_update_infos();
    if (tablet_meta_info.__isset.enable_persistent_index) {
        metadata_update_info->set_enable_persistent_index(tablet_meta_info.enable_persistent_index);
    }
    if (tablet_meta_info.__isset.persistent_index_type) {
        PersistentIndexTypePB index_type = tablet_meta_info.persistent_index_type == TPersistentIndexType::LOCAL
                                                   ? PersistentIndexTypePB::LOCAL
                                                   : PersistentIndexTypePB::CLOUD_NATIVE;
        metadata_update_info->set_persistent_index_type(index_type);
    }
    if (tablet_meta_info.__isset.tablet_schema) {
        auto new_schema = metadata_update_info->mutable_tablet_schema();
        RETURN_IF_ERROR(convert_t_schema_to_pb_schema(tablet_meta_info.tablet_schema, new_schema));
        if (tablet_meta_info.create_schema_file) {
            RETURN_IF_ERROR(_tablet_manager->create_schema_file(tablet_id, *new_schema));
        }
    }

    if (tablet_meta_info.__isset.tablet_range) {
        // A range must always travel with the schema it is to be interpreted against.
        if (!tablet_meta_info.__isset.tablet_schema) {
            return Status::Corruption("tablet meta update carries a range without a tablet schema");
        }
        ASSIGN_OR_RETURN(auto pb_range, TabletRangeHelper::convert_t_range_to_pb_range(tablet_meta_info.tablet_range));
        // Build has no authoritative base metadata version, so only structural checks are possible
        // here; the exact trailing-ADD transition is validated at apply.
        auto new_schema = TabletSchema::create(metadata_update_info->tablet_schema());
        RETURN_IF_ERROR(TabletRangeHelper::validate_range_structural(pb_range, *new_schema));
        metadata_update_info->mutable_tablet_range()->CopyFrom(pb_range);
    }

    // TODO(zhangqiang)
    // aggregate alter txn log
    if (tablet_meta_info.__isset.bundle_tablet_metadata) {
        metadata_update_info->set_bundle_tablet_metadata(tablet_meta_info.bundle_tablet_metadata);
    }

    if (tablet_meta_info.__isset.compaction_strategy) {
        CompactionStrategyPB compaction_strategy = tablet_meta_info.compaction_strategy == TCompactionStrategy::DEFAULT
                                                           ? CompactionStrategyPB::DEFAULT
                                                           : CompactionStrategyPB::REAL_TIME;
        metadata_update_info->set_compaction_strategy(compaction_strategy);
    }

    if (tablet_meta_info.__isset.flat_json_config) {
        FlatJsonConfig cfg;
        cfg.update(tablet_meta_info.flat_json_config);
        cfg.to_pb(metadata_update_info->mutable_flat_json_config());
    }

    RETURN_IF_ERROR(tablet.put_txn_log(std::move(txn_log)));
    return Status::OK();
}

Status SchemaChangeHandler::convert_historical_rowsets(const SchemaChangeParams& sc_params,
                                                       TxnLogPB_OpSchemaChange* op_schema_change) {
    const auto& base_tablet = sc_params.base_tablet;
    const auto& new_tablet = sc_params.new_tablet;
    LOG(INFO) << "begin to convert historical rowsets from base tablet to new tablet. "
              << "base tablet: " << base_tablet.id() << ", new tablet: " << new_tablet.id()
              << ", version: " << base_tablet.version();

    // create schema change procedure
    std::unique_ptr<SchemaChange> sc_procedure;
    auto chunk_changer = sc_params.chunk_changer.get();
    if (sc_params.sc_sorting) {
        LOG(INFO) << "doing sorted schema change for base tablet: " << base_tablet.id();
        size_t memory_limitation =
                static_cast<size_t>(config::memory_limitation_per_thread_for_schema_change) * 1024 * 1024 * 1024;
        sc_procedure = std::make_unique<SortedSchemaChange>(_tablet_manager, sc_params.txn_id, base_tablet,
                                                            sc_params.base_tablet_read_schema, new_tablet,
                                                            chunk_changer, memory_limitation);
        op_schema_change->set_linked_segment(false);
    } else {
        // Note: In current implementation, linked schema change may refer to the segments deleted by gc,
        // so disable linked schema change and will support it in the later version.
        LOG(INFO) << "doing direct schema change for base tablet: " << base_tablet.id()
                  << ", params directly: " << sc_params.sc_directly;
        sc_procedure =
                std::make_unique<DirectSchemaChange>(_tablet_manager, sc_params.txn_id, base_tablet,
                                                     sc_params.base_tablet_read_schema, new_tablet, chunk_changer);
        op_schema_change->set_linked_segment(false);
    }
    RETURN_IF_ERROR(sc_procedure->init());

    // convert rowsets
    auto rowsets = base_tablet.get_rowsets();
    int64_t num_skipped_rowsets = 0;
    // Safe only because linked schema change, which copies the source rowset (predicate included)
    // verbatim instead of re-reading, is never selected above.
    DCHECK(!op_schema_change->linked_segment());
    for (const auto& rowset : rowsets) {
        // A delete-predicate rowset holds no data. The conversion read below applies its predicate
        // to every rowset at or before it, so the rows it removes are already absent from what is
        // rewritten. Converting it would only add a rowset with no segments, no del files and no
        // predicate of its own -- metadata that references nothing, which range-distribution tablet
        // merge rejects.
        const auto& source = rowset->metadata();
        if (source.has_delete_predicate() && source.segment_metas_size() == 0 && source.del_files_size() == 0) {
            num_skipped_rowsets++;
            continue;
        }
        auto st = sc_procedure->process(rowset, op_schema_change->add_rowsets());
        if (!st.ok()) {
            std::string err_msg =
                    fmt::format("failed to convert rowset. base tablet: {}, new tablet: {}, index: {}, status: {}",
                                base_tablet.id(), new_tablet.id(), rowset->index(), st.to_string());
            LOG(WARNING) << err_msg;
            return st;
        }
    }

    auto base_metadata = base_tablet.metadata();
    // no need to copy delete vector file any more
    // new tablet meta can refer existing delete vector file directly
    if (op_schema_change->linked_segment() && base_metadata->has_delvec_meta()) {
        op_schema_change->mutable_delvec_meta()->CopyFrom(base_metadata->delvec_meta());
    }

    LOG(INFO) << "finish convert historical rowsets from base tablet to new tablet. "
              << "base tablet: " << base_tablet.id() << ", new tablet: " << new_tablet.id()
              << ", version: " << base_tablet.version() << ", rowsets emitted: " << op_schema_change->rowsets_size()
              << ", rowsets skipped: " << num_skipped_rowsets;
    return Status::OK();
}

// =============================================================================
// ADD INDEX fast path (lake-only).
//
// Validates the request, translates indexes_to_add (column names, driven by
// the FE catalog schema) into TabletIndexPB (column unique IDs, BE-side),
// and delegates per-segment IDG construction to AddIndexSchemaChange.
//
// On any failure, the error is propagated back to FE rather than retried
// via do_process_alter_tablet: the fast-path request carries
// base_tablet_id == new_tablet_id and no schema diff, so the legacy
// rewrite path would re-process the tablet against itself and double the
// row count. FE's SchemaChangeIndexFastPathClassifier already filters out
// ineligible alters before setting only_add_index=true, so genuine
// failures here represent real BE-side errors that should cancel the
// alter, not silently land in an unsupported fallback shape.
Status SchemaChangeHandler::do_process_add_index_only(const TAlterTabletReqV2& request) {
    StorageMetrics::instance()->lake_add_index_requests_total.increment(1);
    if (!request.__isset.txn_id) {
        StorageMetrics::instance()->lake_add_index_requests_failed.increment(1);
        return Status::InvalidArgument("txn_id not set for ADD INDEX fast path");
    }
    if (!request.__isset.indexes_to_add || request.indexes_to_add.empty()) {
        // Explicit no-op: FE sends an EMPTY index set for a materialized index
        // (rollup / sync MV) whose schema does not carry the indexed column(s) —
        // the index is only built on the metas that contain the columns,
        // mirroring the legacy path which only builds on the base index. This
        // tablet still needs a txn log so the reserved alter version publishes
        // on every tablet of the partition; apply_add_index on an empty op is a
        // pure version advance. (The legacy-rewrite fallback stays forbidden:
        // the fast-path request shape base_tablet_id == new_tablet_id would
        // make it re-process the tablet against itself and duplicate rows.)
        auto txn_log = std::make_shared<TxnLog>();
        txn_log->set_tablet_id(request.new_tablet_id);
        txn_log->set_txn_id(request.txn_id);
        txn_log->mutable_op_add_index()->set_alter_version(request.alter_version);
        LOG(INFO) << "ADD INDEX fast path no-op (no applicable index for this materialized index): tablet="
                  << request.new_tablet_id << " txn_id=" << request.txn_id;
        return _tablet_manager->put_txn_log(std::move(txn_log));
    }

    const int64_t alter_version = request.alter_version;
    ASSIGN_OR_RETURN(auto base_tablet, _tablet_manager->get_tablet(request.base_tablet_id, alter_version));
    // Fast path: shadow tablet == origin tablet (FE sends tabletId for both
    // base_tablet_id and new_tablet_id). Reuse base_tablet; do NOT read the
    // initial metadata at version 1 — on a long-running partition that file
    // has been vacuumed and lookups will 404 on object storage.
    auto& new_tablet = base_tablet;

    // This schema resolves index column names → unique ids and drives every
    // per-segment build below, so it must be the schema FE attached to the
    // request whenever there is one. base_tablet's metadata schema is NOT a safe
    // substitute: ADD INDEX does not change the column set, but the column set
    // can already have changed without tablet metadata knowing, because a
    // metadata-only ADD COLUMN under fast schema evolution v2 updates only the FE
    // catalog and tablet metadata catches up lazily on the next write. Resolving
    // names against tablet metadata in that window fails every ADD INDEX on an
    // ALTER-added column — deterministically, and on an empty table too, since
    // with no writes there is nothing to trigger the catch-up.
    ASSIGN_OR_RETURN(auto new_schema, resolve_authoritative_schema(_tablet_manager, request, base_tablet));

    // Translate each TOlapTableIndex into TabletIndexPB. TOlapTableIndex
    // carries column *names* (driven by FE catalog), and TabletIndexPB uses
    // *unique IDs*. Resolve via new_schema since the new tablet already
    // carries the post-alter schema.
    std::vector<TabletIndexPB> indexes_to_build;
    indexes_to_build.reserve(request.indexes_to_add.size());
    for (const auto& tix : request.indexes_to_add) {
        if (!tix.__isset.index_type) {
            return Status::InvalidArgument("TOlapTableIndex has no index_type");
        }
        if (!tix.__isset.columns || tix.columns.empty()) {
            return Status::InvalidArgument(
                    strings::Substitute("index $0 has no columns", tix.__isset.index_name ? tix.index_name : ""));
        }
        // Validate every indexed column exists in new_schema *before* delegating to
        // TabletIndex::init_from_thrift, whose field_index() lookup is unchecked and
        // would read out of bounds on a missing column. A missing column must fail
        // fast here rather than fall back to do_process_alter_tablet — the fast-path
        // request shape (same tablet for base/new) would make the legacy rewrite
        // re-process the tablet against itself and duplicate rows.
        for (const auto& col_name : tix.columns) {
            auto ordinal = new_schema->field_index(col_name);
            if (ordinal >= new_schema->num_columns()) {
                StorageMetrics::instance()->lake_add_index_requests_failed.increment(1);
                return Status::InternalError(
                        strings::Substitute("ADD INDEX fast path: column $0 not found in new schema. tablet=$1",
                                            col_name, request.new_tablet_id));
            }
        }
        // Build TabletIndexPB via TabletIndex so every field is populated exactly like
        // the standard (segment-rewrite) write path: index id/name/type, the
        // schema-resolved column unique ids, AND the serialized common/index/search
        // property maps. The previous manual construction copied only
        // id/name/type/col_unique_id and dropped index_properties, so NGRAMBF lost
        // gram_num/case_sensitive (and plain bloom lost bloom_filter_fpp); the fast
        // path then built the index with wrong defaults (e.g. gram_num=4) that never
        // matched the query-side predicate ngrams, yielding empty/incorrect results.
        TabletIndex tablet_index;
        RETURN_IF_ERROR(tablet_index.init_from_thrift(tix, *new_schema));
        TabletIndexPB pb;
        tablet_index.to_schema_pb(&pb);
        indexes_to_build.push_back(std::move(pb));
    }

    // Build IDG per segment and assemble the OpAddIndex.
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(request.new_tablet_id);
    txn_log->set_txn_id(request.txn_id);
    auto* op_add_index = txn_log->mutable_op_add_index();
    // Carry the FE-allocated new schema id/version so apply_add_index stamps them
    // onto the tablet metadata schema — this invalidates every by-id schema cache
    // so data loaded after the index (and compaction output) build the new index
    // instead of reusing the cached pre-index schema.

    // Publish the authoritative column definitions, carrying the FE-allocated
    // schema id/version INSIDE them rather than in the standalone new_schema_id /
    // new_schema_version fields.
    //
    // Sending only an id would let apply_add_index stamp FE's new schema id onto
    // tablet-metadata content that still lacks the indexed column;
    // update_metadata_schema() then short-circuits on the matching id and the
    // tablet never fetches the real schema again, freezing a transient FE/BE
    // schema gap into a permanent silent one.
    //
    // Keeping the id out of the standalone fields is what makes this safe across
    // a rolling upgrade. The alter runs on the worker FE assigned at RUNNING, but
    // publish resolves its worker separately at FINISHED_REWRITING, so a log
    // written by an upgraded worker can be applied by one that predates this
    // change. Such a worker ignores new_schema (an unknown field) but would still
    // honour new_schema_id -- and would then perform exactly the id-onto-stale-
    // content stamping described above. With the id reachable only through
    // new_schema, its `op.has_new_schema_id()` gate is false, so it skips schema
    // mutation entirely: the IDG entries still publish and the schema keeps its
    // old id -- the permanent mis-binding is off the table.
    //
    // What this does NOT buy: that worker also never repoints rowset_to_schema
    // pins, and a later write does not either (update_metadata_schema() refreshes
    // metadata->schema(), while archive_current_schema_into_history() pins the
    // existing rowsets to the OLD schema). A compaction of those pinned rowsets
    // then resolves an un-flagged schema, writes no inline index, and drops the
    // sidecar entries with its inputs. On a tablet published by a pre-new_schema
    // worker the index therefore lasts only until compaction, landing in the
    // fixed point pinned by
    // MetaFileTest.test_apply_add_index_old_pin_is_a_compaction_fixed_point. The
    // complete answer is a capability gate (or a wire format an old applier cannot
    // partially apply); this placement is the part that keeps it from being worse.
    //
    // apply_add_index composes this with new_indexes above into the final schema,
    // so the compose logic lives in exactly one place.
    //
    // Emitted only when FE allocated an id for this alter. Without one there is no
    // id to invalidate the by-id schema caches with, and to_schema_pb() would leave
    // FE's *catalog* schema id in place -- installing content under that id would
    // bind it to a schema the caches may already hold. Publishing nothing instead
    // keeps the pre-existing behaviour for such a request.
    if (request.__isset.new_index_schema_id && request.new_index_schema_id > 0) {
        auto* target_schema_pb = op_add_index->mutable_new_schema();
        new_schema->to_schema_pb(target_schema_pb);
        target_schema_pb->set_id(request.new_index_schema_id);
        if (request.__isset.new_index_schema_version) {
            target_schema_pb->set_schema_version(static_cast<int32_t>(request.new_index_schema_version));
        }
    }

    AddIndexSchemaChange sc(_tablet_manager, request.txn_id, base_tablet, new_tablet, std::move(indexes_to_build),
                            alter_version, new_schema, _lake_schema_change_pool);
    auto run_st = sc.run(op_add_index);
    if (!run_st.ok()) {
        // Do NOT fall back to do_process_alter_tablet here. The fast-path
        // request has base_tablet_id == new_tablet_id and no schema diff;
        // the legacy rewrite path would treat that as self-targeted alter
        // and append duplicate rowsets, doubling the visible row count.
        // Surface the error so FE cancels the alter; partially written
        // .idx files have already been cleaned up by the run() failure
        // branch (cleanup_written_idx_files()).
        LOG(WARNING) << "ADD INDEX fast path failed: " << run_st << " tablet=" << request.new_tablet_id;
        StorageMetrics::instance()->lake_add_index_requests_failed.increment(1);
        return run_st;
    }

    LOG(INFO) << "ADD INDEX fast path commit: tablet=" << request.new_tablet_id << " txn_id=" << request.txn_id
              << " segment_entries=" << op_add_index->segment_entries_size()
              << " dcg_entries=" << op_add_index->dcg_entries_size()
              << " new_indexes=" << op_add_index->new_indexes_size();
    StorageMetrics::instance()->lake_idg_files_written_total.increment(op_add_index->segment_entries_size());
    // A failed put keeps the files written above. The error does not say whether the store kept the log (a request
    // can time out after the object was stored), and a log that landed can still be published: another run of
    // this task, a resent or a duplicate one, may report success while this log is the one stored. The txn abort FE
    // sends for a cancelled alter deletes them with the log when the log landed; when it did not, they stay.
    auto put_st = _tablet_manager->put_txn_log(std::move(txn_log));
    TEST_SYNC_POINT_CALLBACK("SchemaChangeHandler::do_process_add_index_only:put_txn_log", &put_st);
    return put_st;
}

// =============================================================================
// DROP INDEX fast path (lake-only).
//
// Metadata-only: builds one OpDropIndex TxnLog with a DroppedIndex entry per
// request.drop_indexes and writes it. Publish merges the tombstones into
// IDG entries via MetaFileBuilder::apply_drop_index and drops matching
// TabletIndexPB from schema.table_indices. Physical .idx cleanup happens
// when compaction later rebuilds the segment (keys absent from the inlined
// footer, the .idx file becomes unreferenced and gets vacuumed).
Status SchemaChangeHandler::do_process_drop_index_only(const TAlterTabletReqV2& request) {
    StorageMetrics::instance()->lake_drop_index_requests_total.increment(1);
    if (!request.__isset.drop_indexes || request.drop_indexes.empty()) {
        LOG(WARNING) << "DROP INDEX fast path called with empty drop_indexes list; tablet=" << request.new_tablet_id;
        return Status::InvalidArgument("drop_indexes is empty for DROP INDEX fast path");
    }
    if (!request.__isset.txn_id) {
        return Status::InvalidArgument("txn_id not set for DROP INDEX fast path");
    }

    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(request.new_tablet_id);
    txn_log->set_txn_id(request.txn_id);
    auto* op = txn_log->mutable_op_drop_index();
    if (request.__isset.alter_version) {
        op->set_drop_version(request.alter_version);
    }

    for (const auto& di : request.drop_indexes) {
        // All three fields identify the drop target and must be present.
        // index_id selects the TabletIndexPB to tombstone; (col_unique_id,
        // index_type) matches the IDG key or legacy footer-embedded payload.
        // Missing any of them would either no-op silently or match the wrong
        // entry (defaults: col_unique_id=0, index_type=INDEX_UNKNOWN), so we
        // reject malformed requests up front.
        if (!di.__isset.index_id || !di.__isset.col_unique_id || !di.__isset.index_type) {
            return Status::InvalidArgument(
                    "DROP INDEX fast path requires index_id, col_unique_id, and index_type on every drop entry");
        }
        auto* d = op->add_dropped();
        d->set_index_id(di.index_id);
        d->set_col_unique_id(di.col_unique_id);
        // Convert Thrift TIndexType to proto IndexType via the shared
        // conversion helper on TabletIndex to stay consistent with the
        // rest of the schema code.
        auto converted = TabletIndex::convert_index_type_from_thrift(di.index_type);
        if (!converted.ok()) {
            return converted.status();
        }
        d->set_index_type(*converted);
    }

    LOG(INFO) << "DROP INDEX fast path commit: tablet=" << request.new_tablet_id << " txn_id=" << request.txn_id
              << " drop_count=" << op->dropped_size();
    return _tablet_manager->put_txn_log(std::move(txn_log));
}

} // namespace starrocks::lake
