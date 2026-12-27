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

#include <atomic>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "cache/cache_options.h"
#include "cache/scan/shared_buffered_input_stream.h"
#include "column/column_access_path.h"
#include "column/vectorized_fwd.h"
#include "common/global_types.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/expr_context.h"
#include "formats/parquet/column_reader.h"
#include "formats/parquet/column_reader_factory.h"
#include "formats/parquet/metadata.h"
#include "formats/parquet/utils.h"
#include "formats/scan_context.h"
#include "gen_cpp/parquet_types.h"
#include "runtime/descriptors.h"
#include "storage_primitive/range.h"
#include "storage_primitive/runtime_filter_predicate.h"

namespace starrocks {
class RandomAccessFile;
struct FormatScannerStats;
class ExprContext;
class TIcebergSchemaField;

namespace parquet {
class ColumnMaterializer;
class FileMetaData;
class LazyMaterializationContext;
class VariantProjectionHandler;
} // namespace parquet
struct TypeDescriptor;
} // namespace starrocks

namespace starrocks::parquet {

struct GroupReaderParam {
    struct Column {
        // parquet field index in root node's children
        int32_t idx_in_parquet;

        // column type in parquet file
        tparquet::Type::type type_in_parquet;

        SlotDescriptor* slot_desc = nullptr;

        const TIcebergSchemaField* t_lake_schema_field = nullptr;

        bool decode_needed;
        bool is_extended_variant_virtual = false;
        std::string source_variant_column_name;
        std::string variant_virtual_leaf_path;

        const TypeDescriptor& slot_type() const { return slot_desc->type(); }
        const SlotId slot_id() const { return slot_desc->id(); }
    };

    // Non-owning pointer to the scanner context. Provides access to all
    // context-derived fields (partition columns, not-existed slots, options,
    // global dicts, etc.) without copying them into every GroupReaderParam.
    // Always non-null when used from FileReader; may be null in unit tests.
    // Non-const because unit tests need to populate the context fields after
    // construction; GroupReader treats it as read-only by convention.
    FormatScanContext* scan_ctx = nullptr;

    // conjunct_ctxs that column is materialized in group reader
    // Mutable per-group-reader shallow copy of the scanner context's by_slot map;
    // update_with_none_existed_slot() erases entries for absent columns.
    std::unordered_map<SlotId, std::vector<ExprContext*>> conjunct_ctxs_by_slot;

    // columns
    std::vector<Column> read_cols;

    FormatScannerStats* stats = nullptr;

    SharedBufferedInputStream* sb_stream = nullptr;

    int chunk_size = 0;

    RandomAccessFile* file = nullptr;

    const FileMetaData* file_metadata = nullptr;

    int64_t modification_time = 0;
    uint64_t file_size = 0;
    const DataCacheOptions* datacache_options;

    // used to identify io coalesce
    std::atomic<int32_t>* lazy_column_coalesce_counter = nullptr;

    // Kept directly in GroupReaderParam for test-compatibility; also used by
    // _get_extended_bigint_value() to read extended_columns from the scan range.
    int32_t scan_range_id = -1;
};

class GroupReader {
    friend class VariantProjectionHandler;

public:
    GroupReader(GroupReaderParam& param, int row_group_number, SkipRowsContextPtr skip_rows_ctx,
                int64_t row_group_first_row);
    ~GroupReader();

    Status init();
    Status prepare();
    const tparquet::ColumnChunk* get_chunk_metadata(SlotId slot_id);
    const ParquetField* get_column_parquet_field(SlotId slot_id);
    ColumnReader* get_column_reader(SlotId slot_id);
    uint64_t get_row_group_first_row() const { return _row_group_first_row; }
    const tparquet::RowGroup* get_row_group_metadata() const;
    Status get_next(ChunkPtr* chunk, size_t* row_count);
    void collect_io_ranges(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                           ColumnIOTypeFlags types = ColumnIOType::PAGES);

    SparseRange<uint64_t> get_range() const { return _range; }
    SparseRange<uint64_t>& get_range() { return _range; }
    const bool get_is_group_filtered() const { return _is_group_filtered; }
    bool& get_is_group_filtered() { return _is_group_filtered; }

private:
    // ── Initialization ───────────────────────────────────────────────────────
    void _set_end_offset(int64_t value) { _end_offset = value; }
    Status _create_column_readers();
    StatusOr<ColumnReaderPtr> _create_reserved_iceberg_column_reader(const SlotDescriptor* slot, int32_t field_id);
    StatusOr<Datum> _get_extended_bigint_value(SlotId slot_id) const;
    StatusOr<ColumnReaderPtr> _create_column_reader(const GroupReaderParam::Column& column);
    void _process_columns_and_conjunct_ctxs();
    bool _try_to_use_dict_filter(const GroupReaderParam::Column& column, ExprContext* ctx,
                                 std::vector<std::string>& sub_field_path, bool is_decode_needed);
    Status _prepare_column_readers() const;
    // Global late materialization lookup: shrink _range to exactly the requested rows, reading at most the _row_id
    // column, before the pages of the other columns are planned.
    Status _locate_lookup_rows();

    // ── get_next() pipeline phases ───────────────────────────────────────────

    // Bundles the per-range mutable state that flows through the filter pipeline.
    struct RowGroupScanState {
        ChunkPtr active_chunk;
        Filter chunk_filter;
        bool has_filter = false;
        size_t row_count = 0;
    };

    // 1. Prune deleted rows: applies deletion bitmap to produce chunk_filter.
    //    Returns true if rows survive; false to skip this range entirely.
    StatusOr<bool> _prune_deleted_rows(const Range<uint64_t>& r, RowGroupScanState& state);

    // 2. Read & filter active columns: reads active physical columns and
    //    evaluates dict / expression filters.  Populates chunk_filter and
    //    fills active_chunk.  Returns true if rows survive.
    StatusOr<bool> _read_and_filter_active_columns(const Range<uint64_t>& r, RowGroupScanState& state,
                                                   LazyMaterializationContext* lazy_ctx);

    // 3. Evaluate compound (multi-slot) conjuncts via scanner_ctxs.
    //    Side columns are appended to active_chunk for predicate evaluation.
    //    lazy_ctx must still be attached.  Returns true if rows survive.
    StatusOr<bool> _evaluate_compound_predicates(const Range<uint64_t>& r, RowGroupScanState& state);

    // 4. Fetch variant sources (unconditional) and evaluate deferred variant
    //    conjuncts (conditional).  Returns true if rows survive.
    StatusOr<bool> _evaluate_variant_predicates(const Range<uint64_t>& r, RowGroupScanState& state);

    // 4.1 Probe join runtime filters against decoded rows, ANDing into chunk_filter
    //     so non-matching rows are dropped before lazy columns are materialized.
    //     Returns true if rows survive.
    StatusOr<bool> _evaluate_runtime_filters(const Range<uint64_t>& r, RowGroupScanState& state);

    // 5. Apply combined chunk_filter, compute post-filter range (internal),
    //    and backfill lazy physical columns + lazy variant sources.
    //    Returns true if rows survive filtering; false to skip this range.
    StatusOr<bool> _filter_and_backfill_lazy(const Range<uint64_t>& r, RowGroupScanState& state);

    // Build the subset of scan_ctx->runtime_filter_preds that this row group can
    // actually serve. Called once per row group after column classification.
    void _setup_runtime_filter_predicates();

    // 6. Emit output: variant projections → physical columns into destination chunk.
    Status _emit_output_columns(RowGroupScanState& state, ChunkPtr* chunk, size_t* row_count);

    // ── Member variables ─────────────────────────────────────────────────────

    // row group meta
    const tparquet::RowGroup* _row_group_metadata = nullptr;
    int64_t _row_group_first_row = 0;
    SkipRowsContextPtr _skip_rows_ctx;

    // column readers for column chunk in row group
    std::unordered_map<SlotId, std::unique_ptr<ColumnReader>> _column_readers;
    // Own the initial-default values the FixedValueColumnReaders of not existed columns point into.
    std::vector<ColumnPtr> _not_existed_default_columns;

    // Column materialization layer over ColumnReaders. Predicate classification
    // still lives in GroupReader until the next refactor steps.
    std::unique_ptr<ColumnMaterializer> _column_materializer;

    // ── Variant handler (always present; empty() when no variant columns) ───
    std::unique_ptr<VariantProjectionHandler> _variant;

    // dict value is empty after conjunct eval, file group can be skipped
    bool _is_group_filtered = false;

    // ── Join runtime filter pushdown ───────────────────────────────────────
    // Per-row-group subset of scan_ctx->runtime_filter_preds, holding only the
    // predicates whose probe column this row group can supply. The subset is
    // required for correctness -- RuntimeFilterPredicates::evaluate() looks up every
    // predicate's column, so a predicate we cannot serve must not be in the list, and
    // which columns exist differs per file after schema evolution. The predicate
    // objects themselves are shared with the scanner context; only this container
    // (which carries the adaptive-sampling state) is per-GroupReader.
    RuntimeFilterPredicates _rf_predicates;
    // Probe columns, in predicate order. `is_active` selects where the decoded column
    // comes from: the active chunk, or an on-demand materialize_slot() lazy read.
    struct RuntimeFilterProbeColumn {
        SlotId slot_id;
        bool is_active;
    };
    std::vector<RuntimeFilterProbeColumn> _rf_probe_columns;

    // param for read row group
    const GroupReaderParam& _param;

    ObjectPool _obj_pool;

    ColumnReaderOptions _column_reader_opts;

    int64_t _end_offset = 0;

    bool _global_dict_applied_in_group = false;

    SparseRange<uint64_t> _range;
    SparseRangeIterator<uint64_t> _range_iter;

    // a flag to reflect prepare() is called
    bool _has_prepared = false;
};

using GroupReaderPtr = std::shared_ptr<GroupReader>;

} // namespace starrocks::parquet
