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

#include <optional>
#include <string>
#include <vector>

#include "column/vectorized_fwd.h"
#include "runtime/descriptors.h"
#include "storage/delta_column_group.h"
#include "storage/olap_common.h"
#include "storage/rowset/segment.h"

namespace starrocks {

class RuntimeState;

} // namespace starrocks

namespace starrocks {

class ColumnIterator;
class SegmentMetaCollecter;
class DeltaColumnGroupLoader;

// Params for MetaReader
// mainly include tablet
struct MetaReaderParams {
    MetaReaderParams();

    int64_t tablet_id;
    Version version = Version(-1, 0);
    const std::vector<SlotDescriptor*>* slots = nullptr;
    RuntimeState* runtime_state = nullptr;

    const std::map<int32_t, std::string>* id_to_names = nullptr;
    const DescriptorTbl* desc_tbl = nullptr;
    int32_t low_card_threshold;

    int chunk_size;

    void check_validation() const { LOG_IF(FATAL, version.first == -1) << "version is not set. tablet=" << tablet_id; }
};

struct SegmentMetaCollecterParams {
    std::vector<std::string> fields;
    std::vector<ColumnId> cids;
    std::vector<bool> read_page;
    std::vector<LogicalType> field_type;
    bool use_page_cache;
    TabletSchemaCSPtr tablet_schema;
    int32_t low_cardinality_threshold;
};

// MetaReader will implements
// 1. read meta info from segment footer
// 2. read dict info from dict page if column is dict encoding type
class MetaReader {
public:
    MetaReader();
    virtual ~MetaReader() = default;

    Status open();

    virtual Status do_get_next(ChunkPtr* chunk) = 0;

    bool has_more();

    struct CollectContext {
        SegmentMetaCollecterParams seg_collecter_params;
        std::vector<std::unique_ptr<SegmentMetaCollecter>> seg_collecters;
        size_t cursor_idx = 0;

        std::vector<int32_t> result_slot_ids;
    };

    const TabletSchemaCSPtr& TEST_tablet_schema() { return _collect_context.seg_collecter_params.tablet_schema; }

protected:
    CollectContext _collect_context;
    bool _is_init{false};
    bool _has_more{false};
    // this variable is introduced to solve compatibility issues,
    // see more details in the description of https://github.com/StarRocks/starrocks/pull/17619
    bool _has_count_agg = false;

    MetaReaderParams _params;

    virtual Status _fill_result_chunk(Chunk* chunk);
    void _fill_empty_result(Chunk* chunk);
    Status _read(Chunk* chunk, size_t n);
};

static const std::string META_COUNT_ROWS = "rows";
static const std::string META_MIN = "min";
static const std::string META_MAX = "max";
static const std::string META_DICT_MERGE = "dict_merge";
static const std::string META_FLAT_JSON_META = "flat_json_meta";
static const std::string META_COUNT_COL = "count";
static const std::string META_COLUMN_SIZE = "column_size";
static const std::string META_COLUMN_COMPRESSED_SIZE = "column_compressed_size";

class SegmentMetaCollectOptions {
public:
    bool is_primary_keys = false;
    uint64_t tablet_id = 0;
    uint32_t segment_id = 0;
    int64_t version = 0;
    // used for primary key tablet to get delta column group
    std::shared_ptr<DeltaColumnGroupLoader> dcg_loader;
    uint32_t pk_rowsetid = 0; // for pk table
    RowsetId rowsetid;        // for non-pk table
    int64_t rss_id = 0;
    // The number of rows of the segment that belong to the tablet, set when it can be less than the whole segment.
    std::optional<uint32_t> owned_num_rows;
};

class SegmentMetaCollecter {
public:
    SegmentMetaCollecter(SegmentSharedPtr segment);
    ~SegmentMetaCollecter();
    Status init(const SegmentMetaCollecterParams* params, const SegmentMetaCollectOptions& options);
    Status open();
    Status collect(std::vector<Column*>* dsts);

public:
    static std::vector<std::string> support_collect_fields;
    static Status parse_field_and_colname(const std::string& item, std::string* field, std::string* col_name);

    using CollectFunc = std::function<Status(ColumnId, Column*, LogicalType)>;
    std::unordered_map<std::string, CollectFunc> support_collect_func;

    // Friend class for testing
    friend class SegmentMetaCollecterTest;

private:
    Status _init_return_column_iterators();
    Status _collect(const std::string& name, ColumnId cid, Column* column, LogicalType type);
    Status _collect_virtual(const std::string& name, const std::string_view col_name, Column* column, LogicalType type);
    StatusOr<const TabletColumn*> _get_tablet_column(ColumnId cid) const;
    StatusOr<ColumnReader*> _get_column_reader(ColumnId cid) const;
    bool _is_missing_default_column(const TabletColumn& column) const;
    Status _collect_dict(ColumnId cid, Column* column, LogicalType type);
    Status _collect_dict_for_flatjson(ColumnId cid, Column* column);
    Status _collect_dict_for_column(ColumnIterator* column_iter, ColumnId cid, Column* column);
    Status _collect_max(ColumnId cid, Column* column, LogicalType type);
    Status _collect_min(ColumnId cid, Column* column, LogicalType type);
    Status _collect_count(ColumnId cid, Column* column, LogicalType type);
    Status _collect_rows(Column* column, LogicalType type);
    Status _collect_flat_json(ColumnId cid, Column* column);
    Status _collect_column_size(ColumnId cid, Column* column, LogicalType type);
    Status _collect_column_compressed_size(ColumnId cid, Column* column, LogicalType type);
    Status _append_default_column_value(ColumnId cid, Column* column);
    Status _collect_count_for_default_column(ColumnId cid, Column* column);
    template <bool is_max>
    Status __collect_max_or_min(ColumnId cid, Column* column, LogicalType type);
    StatusOr<SegmentSharedPtr> _get_dcg_segment(uint32_t ucid);
    StatusOr<std::unique_ptr<ColumnIterator>> _new_dcg_column_iterator(const TabletColumn& column,
                                                                       std::string* filename,
                                                                       FileEncryptionInfo* encryption_info,
                                                                       ColumnAccessPath* path);

    // Recursive helper methods for collecting column sizes
    size_t _collect_column_size_recursive(ColumnReader* col_reader);
    int64_t _collect_column_compressed_size_recursive(ColumnReader* col_reader);
    SegmentSharedPtr _segment;
    // Declared before _column_iterators on purpose: a column iterator can hold raw pointers into the
    // segment and the file it was built from (a delta column group column reads from a .cols segment
    // and its own file), and members are destroyed in reverse declaration order, so the iterators must
    // die first. SegmentIterator gets the same ordering explicitly in close().
    std::unordered_map<std::string, SegmentSharedPtr> _dcg_segments;
    std::unordered_map<ColumnId, std::unique_ptr<RandomAccessFile>> _column_files;
    std::unique_ptr<RandomAccessFile> _read_file;
    std::vector<std::unique_ptr<ColumnIterator>> _column_iterators;
    std::vector<bool> _is_default_value_column_by_cid;
    const SegmentMetaCollecterParams* _params = nullptr;
    int32_t _tablet_id;
    int32_t _rss_id;
    std::optional<uint32_t> _owned_num_rows;
    OlapReaderStatistics _stats;
    // For delta column group
    DeltaColumnGroupList _dcgs;
};

} // namespace starrocks
