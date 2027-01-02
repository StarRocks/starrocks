// Copyright (c) 2021 Beijing Dingshi Zongheng Technology Co., Ltd. All rights reserved.

#include "segment_rewriter.h"

#include <algorithm>

#include "base/container/raw_container.h"
#include "base/path/filesystem_util.h"
#include "base/simd/simd.h"
#include "base/string/slice.h"
#include "base/testutil/sync_point.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/chunk_schema_helper.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "gen_cpp/segment.pb.h"
#include "gutil/casts.h"
#include "gutil/strings/fastmem.h"
#include "platform/key_cache.h"
#include "runtime/current_thread.h"
#include "storage/chunk_helper.h"
#include "storage/lake/types_fwd.h"
#include "storage/pk_vector_chunk_size.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_file_info.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"

namespace starrocks {

SegmentRewriter::SegmentRewriter() = default;

namespace {

constexpr size_t kRewriteCopyBufferSize = 1024 * 1024; // 1 MB

// Copy |size| bytes of |src|, starting at |offset|, to the end of |dest|. |src| is read as the
// SEGMENT it is, not as the file it lives in: for a bundled segment the caller opens it through
// new_random_access_file_with_bundling, so offset 0 is the start of this segment's slice and
// decryption (if any) happens on the way out.
Status copy_segment_bytes(RandomAccessFile* src, WritableFile* dest, uint64_t offset, uint64_t size) {
    std::string read_buffer;
    raw::stl_string_resize_uninitialized(&read_buffer, kRewriteCopyBufferSize);
    while (size > 0) {
        if (size < read_buffer.size()) {
            raw::stl_string_resize_uninitialized(&read_buffer, size);
        }
        // TODO(cbl): data is decrypted from src, then copy to dest re-encrypted,
        // possible optimization opportunity to eliminate some decryption/encryption
        RETURN_IF_ERROR(src->read_at_fully(offset, read_buffer.data(), read_buffer.size()));
        RETURN_IF_ERROR(dest->append(read_buffer));

        offset += read_buffer.size();
        size -= read_buffer.size();
    }
    return Status::OK();
}

} // namespace

// Append to |out_ids| the ids of vector indexes whose .vi the dest segment will have. Shared-nothing
// callers pass out_ids == nullptr (empty path map), so nothing is recorded.
static void record_rewrite_vector_index_ids(const SegmentWriter& writer, std::vector<int64_t>* out_ids) {
    if (out_ids == nullptr) {
        return;
    }
    if (writer.defer_vector_index_build()) {
        if (writer.num_rows() < writer.vector_index_build_threshold()) {
            return;
        }
    } else if (!writer.has_vector_index_written()) {
        return;
    }
    for (const auto& [index_id, _] : writer.vector_index_file_paths()) {
        out_ids->push_back(index_id);
    }
}

Status SegmentRewriter::rewrite_partial_update(const FileInfo& src, FileInfo* dest,
                                               const std::shared_ptr<const TabletSchema>& tschema,
                                               const std::shared_ptr<FlatJsonConfig>& flat_json_config,
                                               std::vector<uint32_t>& column_ids, MutableColumns& columns,
                                               uint32_t segment_id, const FooterPointerPB& partial_rowset_footer,
                                               SegmentFileMark segment_file_mark,
                                               RewriteVectorIndexOptions vector_index_opts,
                                               std::vector<int64_t>* out_vector_index_ids) {
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dest->path));
    RandomAccessFileOptions ropts;
    WritableFileOptions wopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    if (!src.encryption_meta.empty()) {
        ASSIGN_OR_RETURN(ropts.encryption_info, KeyCache::instance().unwrap_encryption_meta(src.encryption_meta));
        wopts.encryption_info = ropts.encryption_info;
        dest->encryption_meta = src.encryption_meta;
    }
    ASSIGN_OR_RETURN(auto rfile, fs->new_random_access_file_with_bundling(ropts, src));
    ASSIGN_OR_RETURN(auto wfile, fs->new_writable_file(wopts, dest->path));

    if (UNLIKELY(column_ids.empty())) {
        // The current schema leaves this rewrite nothing to backfill -- a DROP COLUMN can land
        // between the partial write and its publish and take the unmodified columns with it -- so
        // the rewrite degenerates to copying the source segment out under the new name.
        //
        // It still has to go through |rfile|. A bundled source is one slice of a physical file
        // shared with the other tablets of the same load, so copying the file at src.path wholesale
        // would hand the destination the entire bundle while the metadata records only this slice's
        // size and (apply_opwrite unbundles a rewritten rowset) no offset. A reader that trusts the
        // recorded size then looks for the footer 12 bytes before the slice length INSIDE the
        // bundle, fails the magic number check, and the segment stays unreadable forever -- nothing
        // repairs it, because compaction has to read it too.
        ASSIGN_OR_RETURN(const int64_t segment_size, rfile->get_size());
        RETURN_IF_ERROR(copy_segment_bytes(rfile.get(), wfile.get(), 0, segment_size));
        RETURN_IF_ERROR(wfile->close());
        dest->size = segment_size;
        return Status::OK();
    }

    SegmentFooterPB footer;
    RETURN_IF_ERROR(Segment::parse_segment_footer(rfile.get(), &footer, nullptr, &partial_rowset_footer));
    // keep the partial rowset footer in dest file
    // because be may be crash during update rowset meta
    uint64_t remaining = partial_rowset_footer.position() + partial_rowset_footer.size();
    RETURN_IF_ERROR(copy_segment_bytes(rfile.get(), wfile.get(), 0, remaining));

    SegmentWriterOptions opts;
    opts.flat_json_config = flat_json_config;
    opts.segment_file_mark = std::move(segment_file_mark);
    // Direct how vector indexes on the rewritten columns are produced. Shared-data sync mode
    // passes location-provider-resolved .vi paths so the SegmentWriter writes them at the
    // reader-visible path (instead of the empty-segment_file_mark IndexDescriptor fallback, which
    // is unreachable via the location provider); async mode sets defer so .vi generation is left
    // to the FE-scheduled VectorIndexBuildTask. Shared-nothing leaves all at their defaults.
    opts.vector_index_file_paths = std::move(vector_index_opts.file_paths);
    opts.defer_vector_index_build = vector_index_opts.defer_build;
    opts.vector_index_build_threshold = vector_index_opts.build_threshold;
    SegmentWriter writer(std::move(wfile), segment_id, tschema, opts);
    RETURN_IF_ERROR(writer.init(column_ids, false, &footer));

    auto schema = ChunkHelper::convert_schema(tschema, column_ids);
    auto chunk = ChunkFactory::new_chunk(schema, columns[0]->size());
    for (int i = 0; i < columns.size(); ++i) {
        chunk->get_column_by_index(i).reset(std::move(columns[i]));
    }
    uint64_t index_size = 0;
    uint64_t segment_file_size;
    RETURN_IF_ERROR(writer.append_chunk(*chunk));
    RETURN_IF_ERROR(writer.finalize_columns(&index_size));
    TEST_ERROR_POINT("SegmentRewriter::rewrite1");
    RETURN_IF_ERROR(writer.finalize_footer(&segment_file_size));

    record_rewrite_vector_index_ids(writer, out_vector_index_ids);
    dest->size = segment_file_size;
    return Status::OK();
}

// This function is used when the auto-increment column is not specified in partial update.
// In this function, we use the segment iterator to read the old data, replace the old auto
// increment column, and rewrite the full segment file through SegmentWriter.
// Turn a cross-publish ownership mask into a selection over the source rows
// [|source_row_base|, +|num_rows|).
//
// |owned| covers the run of rows the publish iterator emitted, which starts at |emitted_rowid_base|:
// a rowid-narrowed read -- what a sort-key == PK tablet gets, because there the tablet range does
// resolve to a rowid interval -- emits a slice rather than the whole file. A source row outside that
// run was never offered to this tablet and belongs to no one here, so it is dropped along with the
// rows the mask excludes. Shared by both owned-only rewrites so the arithmetic exists once, and the
// window is what lets a caller reading its source in chunks translate into the mask rather than slice
// it: the emitted run can stop well before the source ends, and a slice taken past the mask's end is
// undefined behavior.
Filter SegmentRewriter::build_owned_selection(size_t source_row_base, size_t num_rows, uint32_t emitted_rowid_base,
                                              const Filter& owned) {
    Filter selection(num_rows, 0);
    for (size_t i = 0; i < num_rows; i++) {
        const size_t source_row = source_row_base + i;
        if (source_row >= emitted_rowid_base && source_row - emitted_rowid_base < owned.size()) {
            selection[i] = owned[source_row - emitted_rowid_base];
        }
    }
    return selection;
}

Status SegmentRewriter::rewrite_partial_update_owned_only(
        const FileInfo& src, SegmentFileInfo* dest, const std::shared_ptr<const TabletSchema>& tschema,
        const std::shared_ptr<FlatJsonConfig>& flat_json_config, const std::vector<uint32_t>& resolved_column_ids,
        MutableColumns& resolved_columns, const Filter& owned, uint32_t emitted_rowid_base, uint32_t segment_id,
        const FooterPointerPB& partial_rowset_footer, SegmentFileMark segment_file_mark,
        RewriteVectorIndexOptions vector_index_opts, std::vector<int64_t>* out_vector_index_ids) {
    RETURN_ERROR_IF_FALSE(resolved_column_ids.size() == resolved_columns.size(),
                          "resolved column ids and columns disagree");
    // An empty mask is legitimate and means the iterator emitted nothing: every row of the source
    // belongs to a sibling, and the output keeps none of them. build_owned_selection already answers
    // that way (no source row falls inside a zero-length window), and the size check below still
    // catches a caller that simply forgot to pass its mask, since its resolved columns would not be
    // empty either.
    for (const auto& column : resolved_columns) {
        RETURN_ERROR_IF_FALSE(column->size() == owned.size(),
                              "a resolved column does not span the rows the iterator emitted");
    }
    // Whatever the resolved set does not cover is what the load actually wrote, and those are the only
    // columns physically present in the source segment.
    std::set<uint32_t> resolved(resolved_column_ids.begin(), resolved_column_ids.end());
    std::vector<uint32_t> written_column_ids;
    written_column_ids.reserve(tschema->num_columns() - resolved.size());
    for (uint32_t i = 0, n = tschema->num_columns(); i < n; i++) {
        if (resolved.count(i) == 0) {
            written_column_ids.emplace_back(i);
        }
    }
    RETURN_ERROR_IF_FALSE(!written_column_ids.empty(), "a partial segment with no written column");

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dest->path));
    RandomAccessFileOptions ropts;
    WritableFileOptions wopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    if (!src.encryption_meta.empty()) {
        ASSIGN_OR_RETURN(ropts.encryption_info, KeyCache::instance().unwrap_encryption_meta(src.encryption_meta));
        wopts.encryption_info = ropts.encryption_info;
        dest->encryption_meta = src.encryption_meta;
    }

    // Segment keys its column readers on unique id, so the full tablet schema is safe for a partial
    // segment: the columns the load did not write simply get no reader. The iterator asks for the
    // written ones only, which is exactly what the file holds.
    size_t footer_length_hint = 16 * 1024;
    ASSIGN_OR_RETURN(auto segment,
                     Segment::open(fs, src, segment_id, tschema, &footer_length_hint, &partial_rowset_footer));

    auto written_schema = ChunkHelper::convert_schema(tschema, written_column_ids);
    OlapReaderStatistics stats;
    SegmentReadOptions read_opts;
    read_opts.fs = fs;
    read_opts.stats = &stats;
    read_opts.chunk_size = get_pk_vector_chunk_size();
    ASSIGN_OR_RETURN(auto iter, segment->new_iterator(written_schema, read_opts));

    // Read the source through, keeping only the rows this tablet owns. |owned| covers the run of rows
    // the publish iterator emitted, which starts at |emitted_rowid_base| -- a rowid-narrowed read on a
    // sort-key == PK tablet emits a slice, not the whole file -- so a source row outside that run is
    // not this tablet's either and is dropped with the rest.
    auto kept = ChunkFactory::new_chunk(written_schema, owned.size());
    auto chunk = ChunkFactory::new_chunk(written_schema, read_opts.chunk_size);
    size_t source_row = 0;
    while (true) {
        chunk->reset();
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        RETURN_IF_ERROR(st);
        const size_t chunk_rows = chunk->num_rows();
        if (chunk_rows == 0) {
            continue;
        }
        // This read is not narrowed, so it walks the whole source while |owned| covers only the
        // emitted run: hand the helper this chunk's absolute position in the source and let it
        // translate. Re-slicing the mask per chunk instead reads past its end as soon as the read
        // passes the run, which is any narrowed run that does not reach the last chunk.
        chunk->filter(build_owned_selection(source_row, chunk_rows, emitted_rowid_base, owned));
        source_row += chunk_rows;
        kept->append(*chunk);
    }
    iter->close();

    // The resolved columns are indexed like |owned|, so the same mask leaves the two halves paired.
    auto resolved_schema = ChunkHelper::convert_schema(tschema, resolved_column_ids);
    auto resolved_chunk = ChunkFactory::new_chunk(resolved_schema, owned.size());
    for (size_t i = 0; i < resolved_columns.size(); i++) {
        resolved_chunk->get_column_by_index(i).reset(std::move(resolved_columns[i]));
    }
    resolved_chunk->filter(owned);
    RETURN_ERROR_IF_FALSE(kept->num_rows() == resolved_chunk->num_rows(),
                          "written and resolved halves disagree after filtering");

    auto full_schema = ChunkHelper::convert_schema(tschema);
    auto out = ChunkFactory::new_chunk(full_schema, kept->num_rows());
    for (size_t i = 0; i < written_column_ids.size(); i++) {
        out->get_column_by_index(written_column_ids[i]) = kept->get_column_by_index(i);
    }
    for (size_t i = 0; i < resolved_column_ids.size(); i++) {
        out->get_column_by_index(resolved_column_ids[i]) = resolved_chunk->get_column_by_index(i);
    }

    ASSIGN_OR_RETURN(auto wfile, fs->new_writable_file(wopts, dest->path));
    SegmentWriterOptions opts;
    opts.flat_json_config = flat_json_config;
    opts.segment_file_mark = std::move(segment_file_mark);
    opts.vector_index_file_paths = std::move(vector_index_opts.file_paths);
    opts.defer_vector_index_build = vector_index_opts.defer_build;
    opts.vector_index_build_threshold = vector_index_opts.build_threshold;
    SegmentWriter writer(std::move(wfile), segment_id, tschema, opts);
    // Every column is present, so unlike the copy-and-append rewrite this never has to satisfy the
    // sort key out of a value-only column set.
    RETURN_IF_ERROR(writer.init());
    RETURN_IF_ERROR(writer.append_chunk(*out));
    uint64_t index_size = 0;
    uint64_t segment_file_size = 0;
    uint64_t footer_position = 0;
    RETURN_IF_ERROR(writer.finalize(&segment_file_size, &index_size, &footer_position));

    record_rewrite_vector_index_ids(writer, out_vector_index_ids);
    dest->size = segment_file_size;
    // The output holds fewer rows than its source, over a narrower stretch of the sort key, and
    // nothing downstream can infer either: the replacement metadata is copied from the source
    // segment, so unless this rewrite hands over its own the segment goes on advertising the shared
    // segment's -- a row count the persistent-index rebuild accounting and the split statistics both
    // read, and sort-key bounds and samples that tablet splitting and range-split compaction read,
    // the latter addressing rows this file no longer holds. The writer collected the sort-key fields
    // over exactly the rows that were kept.
    writer.write_sort_key_fields_to(*dest);
    dest->num_rows = static_cast<int64_t>(out->num_rows());
    dest->dropped_unowned_rows = true;
    return Status::OK();
}

Status SegmentRewriter::rewrite_auto_increment(const std::string& src_path, const std::string& dest_path,
                                               const TabletSchemaCSPtr& tschema,
                                               const std::shared_ptr<FlatJsonConfig>& flat_json_config,
                                               AutoIncrementPartialUpdateState& auto_increment_partial_update_state,
                                               std::vector<uint32_t>& column_ids, MutableColumns* columns,
                                               SegmentFileMark segment_file_mark) {
    if (column_ids.size() == 0) {
        DCHECK_EQ(columns, nullptr);
    }

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dest_path));

    uint32_t auto_increment_column_id = 0;
    for (const auto& col : tschema->columns()) {
        if (col.is_auto_increment()) {
            break;
        }
        ++auto_increment_column_id;
    }
    uint32_t segment_id = auto_increment_partial_update_state.segment_id;
    Rowset* rowset = auto_increment_partial_update_state.rowset;
    RETURN_IF_ERROR(rowset->load());

    uint32_t num_rows = rowset->segments()[segment_id]->num_rows();

    // The last column of a row store table packs the values of each row, the id too. Do not copy it: append_chunk()
    // packs the rows again, with the ids that they get here.
    size_t num_columns = tschema->num_columns();
    if (tschema->columns().back().name() == Schema::FULL_ROW_COLUMN) {
        --num_columns;
    }

    std::vector<uint32_t> src_column_ids;
    std::set<uint32_t> update_columns_set(column_ids.begin(), column_ids.end());

    for (auto i = 0; i < num_columns; ++i) {
        if (i != auto_increment_column_id && update_columns_set.find(i) == update_columns_set.end()) {
            src_column_ids.emplace_back(i);
        }
    }
    Schema src_schema = ChunkHelper::convert_schema(tschema, src_column_ids);

    auto chunk_shared_ptr = ChunkFactory::new_chunk(src_schema, num_rows);
    auto read_chunk = chunk_shared_ptr.get();

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = fs;
    seg_options.stats = &stats;
    seg_options.chunk_size = num_rows;
    seg_options.temporary_data = true;

    ASSIGN_OR_RETURN(auto itr, rowset->segments()[segment_id]->new_iterator(src_schema, seg_options));

    if (itr) {
        auto st = itr->get_next(read_chunk);
        itr->close();
        // Do NOT swallow the read error: a transient read failure (page crc / decompress / io) here would
        // otherwise leave read_chunk short, and the downstream append_chunk would silently emit a segment whose
        // key columns have fewer rows than the value columns (segment num_rows=0 while value columns=N).
        TEST_SYNC_POINT_CALLBACK("SegmentRewriter::rewrite_auto_increment:get_next", &st);
        RETURN_IF_ERROR(st);
        TEST_SYNC_POINT_CALLBACK("SegmentRewriter::rewrite_auto_increment:read_chunk", read_chunk);
        if (UNLIKELY(read_chunk->num_rows() != num_rows)) {
            auto msg = "rewrite_auto_increment: read " + std::to_string(read_chunk->num_rows()) +
                       " rows from partial segment " + src_path + " but expected " + std::to_string(num_rows) +
                       " rows (partial-update/auto-increment segment read inconsistency)";
            LOG(ERROR) << msg;
            return Status::InternalError(msg);
        }
    }

    WritableFileOptions wopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    ASSIGN_OR_RETURN(auto wfile, fs->new_writable_file(wopts, dest_path));

    std::vector<uint32_t> full_column_ids(tschema->num_columns());
    std::iota(full_column_ids.begin(), full_column_ids.end(), 0);
    auto schema = ChunkHelper::convert_schema(
            tschema, std::vector<uint32_t>(full_column_ids.begin(), full_column_ids.begin() + num_columns));
    auto chunk = ChunkFactory::new_chunk(schema, num_columns);

    size_t update_columns_index = 0;
    size_t read_columns_index = 0;
    for (int i = 0; i < num_columns; ++i) {
        if (i == auto_increment_column_id) {
            chunk->get_column_by_index(i).reset(std::move(auto_increment_partial_update_state.write_column));
        } else if (update_columns_set.find(i) != update_columns_set.end()) {
            chunk->get_column_by_index(i).reset(std::move((*columns)[update_columns_index]));
            ++update_columns_index;
        } else {
            chunk->get_column_by_index(i).swap(read_chunk->get_column_by_index(read_columns_index));
            read_columns_index++;
        }
    }

    SegmentWriterOptions opts;
    opts.flat_json_config = flat_json_config;
    opts.segment_file_mark = std::move(segment_file_mark);
    SegmentWriter writer(std::move(wfile), segment_id, tschema, opts);
    RETURN_IF_ERROR(writer.init(full_column_ids, true));

    uint64_t index_size = 0;
    uint64_t segment_file_size;
    RETURN_IF_ERROR(writer.append_chunk(*chunk));
    RETURN_IF_ERROR(writer.finalize_columns(&index_size));
    TEST_ERROR_POINT("SegmentRewriter::rewrite2");
    RETURN_IF_ERROR(writer.finalize_footer(&segment_file_size));

    return Status::OK();
}

// This function is used when the auto-increment column is not specified in partial update.
// In this function, we use the segment iterator to read the old data, replace the old auto
// increment column, and rewrite the full segment file through SegmentWriter.
Status SegmentRewriter::rewrite_auto_increment_lake(
        const FileInfo& src, SegmentFileInfo* dest, const TabletSchemaCSPtr& tschema,
        const std::shared_ptr<FlatJsonConfig>& flat_json_config,
        starrocks::lake::AutoIncrementPartialUpdateState& auto_increment_partial_update_state,
        const std::vector<uint32_t>& unmodified_column_ids, MutableColumns* unmodified_column_data,
        const starrocks::lake::Tablet* tablet, RewriteVectorIndexOptions vector_index_opts,
        std::vector<int64_t>* out_vector_index_ids, const Filter& owned, uint32_t emitted_rowid_base,
        bool filter_unowned) {
    if (unmodified_column_ids.size() == 0) {
        DCHECK_EQ(unmodified_column_data, nullptr);
    }

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dest->path));

    ColumnId auto_increment_column_id = 0;
    for (const auto& col : tschema->columns()) {
        if (col.is_auto_increment()) {
            break;
        }
        ++auto_increment_column_id;
    }
    uint32_t segment_id = auto_increment_partial_update_state.segment_id;

    std::vector<ColumnId> modified_column_ids;
    std::set<ColumnId> unmodified_column_id_set(unmodified_column_ids.begin(), unmodified_column_ids.end());

    for (auto i = 0; i < tschema->num_columns(); ++i) {
        if (i != auto_increment_column_id && unmodified_column_id_set.count(i) == 0) {
            modified_column_ids.emplace_back(i);
        }
    }
    Schema src_schema = ChunkHelper::convert_schema(tschema, modified_column_ids);

    size_t footer_sine_hint = 16 * 1024;
    auto tablet_mgr = tablet->tablet_mgr();
    // not fill data and meta cache
    auto fill_cache = false;
    LakeIOOptions lake_io_opts{.fill_data_cache = fill_cache, .buffer_size = -1};
    ASSIGN_OR_RETURN(auto segment,
                     tablet_mgr->load_segment(src, segment_id, &footer_sine_hint, lake_io_opts, fill_cache, tschema));
    uint32_t num_rows = segment->num_rows();

    auto chunk_shared_ptr = ChunkFactory::new_chunk(src_schema, num_rows);
    auto read_chunk = chunk_shared_ptr.get();

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = fs;
    seg_options.stats = &stats;
    seg_options.chunk_size = num_rows;
    seg_options.temporary_data = true;

    // Read data from the (partial) segment file generated by this import task
    ASSIGN_OR_RETURN(auto itr, segment->new_iterator(src_schema, seg_options));
    RETURN_IF_ERROR(itr->get_next(read_chunk));
    if (UNLIKELY(read_chunk->num_rows() != num_rows)) {
        LOG(ERROR) << "Unexpected row number. expected=" << num_rows << " real=" << read_chunk->num_rows();
        return Status::InternalError("Unexpected row count");
    }
    itr->close();

    // On a split cross publish the source segment holds the siblings' rows too. Drop them here so the
    // output is private with no foreign rows in it. |owned| covers the run of rows the publish
    // iterator EMITTED, starting at |emitted_rowid_base| -- a rowid-narrowed read emits a slice, not
    // the whole file -- so a source row outside that run is not this tablet's either, and the columns
    // the caller supplies are indexed like |owned| and take the same mask.
    // Asked explicitly rather than inferred from |owned| being empty: a narrowed iterator that emitted
    // NOTHING reports an empty mask and still has to filter -- keeping none of the source's rows -- while
    // an ordinary publish reports an empty mask and must keep all of them. The two are indistinguishable
    // from the mask alone, and reading it the second way here would pair every source row with the zero
    // resolved rows the caller computed.
    if (filter_unowned) {
        // The whole source arrives in one chunk here (chunk_size == num_rows above), so the window
        // starts at source row 0.
        const size_t kept_rows = read_chunk->filter(build_owned_selection(0, num_rows, emitted_rowid_base, owned));
        if (unmodified_column_data != nullptr) {
            for (auto& column : *unmodified_column_data) {
                RETURN_ERROR_IF_FALSE(column->size() == owned.size(),
                                      "an unmodified column does not span the rows the iterator emitted");
                (void)column->filter(owned);
            }
        }
        auto& ai_column = auto_increment_partial_update_state.write_column;
        if (ai_column != nullptr) {
            RETURN_ERROR_IF_FALSE(ai_column->size() == owned.size(),
                                  "the auto-increment column does not span the rows the iterator emitted");
            (void)ai_column->filter(owned);
        }
        RETURN_ERROR_IF_FALSE(ai_column == nullptr || ai_column->size() == kept_rows,
                              "auto-increment and written halves disagree after filtering");
        num_rows = static_cast<uint32_t>(kept_rows);
    }

    WritableFileOptions wopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    if (!src.encryption_meta.empty()) {
        ASSIGN_OR_RETURN(wopts.encryption_info, KeyCache::instance().unwrap_encryption_meta(src.encryption_meta));
        dest->encryption_meta = src.encryption_meta;
    }
    ASSIGN_OR_RETURN(auto wfile, fs->new_writable_file(wopts, dest->path));

    auto schema = tschema->schema();
    auto chunk = ChunkFactory::new_chunk(*schema, num_rows);

    // Fill in the values of columns that have not been modified
    size_t unmodified_column_index = 0;
    size_t modified_column_index = 0;
    for (ColumnId i = 0, sz = tschema->num_columns(); i < sz; ++i) {
        if (i == auto_increment_column_id) {
            chunk->get_column_by_index(i).reset(std::move(auto_increment_partial_update_state.write_column));
        } else if (unmodified_column_id_set.count(i) > 0) {
            chunk->get_column_by_index(i).reset(std::move(unmodified_column_data->at(unmodified_column_index)));
            ++unmodified_column_index;
        } else {
            chunk->get_column_by_index(i).swap(read_chunk->get_column_by_index(modified_column_index));
            ++modified_column_index;
        }
    }

    // Write a complete segment file. All columns (including any vector-indexed one) go through
    // column writers here, so unlike rewrite_partial_update the inline (sync) vector index build
    // covers the whole schema; see RewriteVectorIndexOptions for the shared-data/-nothing split.
    SegmentWriterOptions opts;
    opts.flat_json_config = flat_json_config;
    opts.vector_index_file_paths = std::move(vector_index_opts.file_paths);
    opts.defer_vector_index_build = vector_index_opts.defer_build;
    opts.vector_index_build_threshold = vector_index_opts.build_threshold;
    SegmentWriter writer(std::move(wfile), segment_id, tschema, opts);
    RETURN_IF_ERROR(writer.init());

    uint64_t index_size = 0;
    uint64_t segment_file_size;
    RETURN_IF_ERROR(writer.append_chunk(*chunk));
    RETURN_IF_ERROR(writer.finalize_columns(&index_size));
    TEST_ERROR_POINT("SegmentRewriter::rewrite3");
    RETURN_IF_ERROR(writer.finalize_footer(&segment_file_size));

    record_rewrite_vector_index_ids(writer, out_vector_index_ids);
    dest->size = segment_file_size;
    // Same duty as the owned-only rewrite above once this filtered rows out; num_rows already tracks
    // what survived. Keyed on the decision, not on the mask being non-empty: a narrowed emit that owns
    // NONE of the source reports an empty mask and still filters, down to a zero-row file, and that
    // file must not go on advertising the source's row count and sort-key bounds -- which is exactly
    // what MetaFileBuilder keys off dropped_unowned_rows to prevent. Without the filtering this
    // rewrite reproduces every source row in place, so the source's own fields still describe it.
    if (filter_unowned) {
        writer.write_sort_key_fields_to(*dest);
        dest->num_rows = static_cast<int64_t>(num_rows);
        dest->dropped_unowned_rows = true;
    }
    return Status::OK();
}

// Zero-pads every non-NULL value of the CHAR column |column| to the column's length and leaves every NULL cell
// empty. ChunkHelper::padding_char_column() gives a NULL cell the full length too, which no reader needs: the
// indexes skip a NULL row, and a scan returns NULL whatever bytes the row holds. The merged columns of a segment of
// new keys hold the NULL cells of a column the load omits in no bytes, so padding them would take length x rows
// bytes per CHAR column; rewrite_partial_update() writes such cells empty as well.
static void pad_non_null_char_values(const TabletSchemaCSPtr& tschema, const Field& field, Column* column) {
    const size_t num_rows = column->size();
    auto* binary = down_cast<BinaryColumn*>(ColumnHelper::get_data_column(column));
    const uint8_t* null_data = nullptr;
    size_t num_nulls = 0;
    if (field.is_nullable() && column->has_null()) {
        null_data = down_cast<NullableColumn*>(column)->null_column()->get_data().data();
        num_nulls = SIMD::count_nonzero(null_data, num_rows);
    }
    // Looked up by name, as ChunkHelper::padding_char_column() does.
    const uint64_t len = tschema->column(tschema->field_index(field.name())).length();
    const uint64_t final_offset = len * (num_rows - num_nulls);

    auto new_binary = BinaryColumn::create();
    auto& new_offset = new_binary->get_offset();
    auto& new_bytes = new_binary->get_bytes();
    new_offset.resize_uninitialized(num_rows + 1, final_offset);
    new_bytes.assign(final_offset, 0);

    const auto& bytes = binary->get_bytes();
    binary->get_offset().visit_storage([&](const auto& offsets) {
        uint64_t to = 0;
        for (size_t i = 0; i < num_rows; ++i) {
            if (null_data != nullptr && null_data[i] != 0) {
                continue;
            }
            const size_t size = std::min<uint64_t>(len, offsets[i + 1] - offsets[i]);
            strings::memcpy_inlined(new_bytes.data() + to, bytes.data() + offsets[i], size);
            to += len;
        }
    });
    new_offset.visit_storage([&](auto& offsets) {
        using OffsetValue = typename std::decay_t<decltype(offsets)>::value_type;
        uint64_t end = 0;
        offsets[0] = 0;
        for (size_t i = 0; i < num_rows; ++i) {
            if (null_data == nullptr || null_data[i] == 0) {
                end += len;
            }
            offsets[i + 1] = static_cast<OffsetValue>(end);
        }
    });

    if (field.is_nullable()) {
        auto* nullable_column = down_cast<NullableColumn*>(column);
        auto null_column = NullColumn::static_pointer_cast(std::move(*nullable_column->null_column()).mutate());
        auto new_column = NullableColumn::create(std::move(new_binary), std::move(null_column));
        new_column->swap_column(*column);
    } else {
        new_binary->swap_column(*column);
    }
}

// FLEXIBLE-on-ROW masked full-row rewrite. See the header for the contract. Assembles a COMPLETE
// chunk = KEY columns (read from the |src| .upt segment) + the caller-merged value columns, and
// writes a fresh full segment through column writers over the whole schema.
Status SegmentRewriter::rewrite_full_row_lake(const FileInfo& src, FileInfo* dest, const TabletSchemaCSPtr& tschema,
                                              const std::shared_ptr<FlatJsonConfig>& flat_json_config,
                                              const std::vector<uint32_t>& value_column_ids,
                                              MutableColumns& value_columns, uint32_t segment_id,
                                              const starrocks::lake::Tablet* tablet,
                                              RewriteVectorIndexOptions vector_index_opts,
                                              std::vector<int64_t>* out_vector_index_ids) {
    if (value_column_ids.size() != value_columns.size()) {
        return Status::InternalError("rewrite_full_row_lake: value_column_ids/value_columns length mismatch");
    }

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dest->path));

    // The non-key value columns are supplied by the caller (the masked merge). The complement -- read
    // from the .upt src segment -- is exactly the KEY columns. (Auto-increment + flexible is rejected
    // upstream, so there is no auto-increment column to special-case here.)
    std::set<ColumnId> value_column_id_set(value_column_ids.begin(), value_column_ids.end());
    std::vector<ColumnId> key_column_ids;
    for (ColumnId i = 0, sz = tschema->num_columns(); i < sz; ++i) {
        if (value_column_id_set.count(i) == 0) {
            key_column_ids.emplace_back(i);
        }
    }
    Schema key_schema = ChunkHelper::convert_schema(tschema, key_column_ids);

    size_t footer_size_hint = 16 * 1024;
    auto tablet_mgr = tablet->tablet_mgr();
    // not fill data and meta cache
    auto fill_cache = false;
    LakeIOOptions lake_io_opts{.fill_data_cache = fill_cache, .buffer_size = -1};
    ASSIGN_OR_RETURN(auto segment,
                     tablet_mgr->load_segment(src, segment_id, &footer_size_hint, lake_io_opts, fill_cache, tschema));
    uint32_t num_rows = segment->num_rows();

    auto key_chunk_shared_ptr = ChunkFactory::new_chunk(key_schema, num_rows);
    auto read_chunk = key_chunk_shared_ptr.get();

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = fs;
    seg_options.stats = &stats;
    seg_options.chunk_size = num_rows;
    seg_options.temporary_data = true;

    // Read the KEY columns from the (partial) .upt segment file generated by this import task.
    ASSIGN_OR_RETURN(auto itr, segment->new_iterator(key_schema, seg_options));
    RETURN_IF_ERROR(itr->get_next(read_chunk));
    if (UNLIKELY(read_chunk->num_rows() != num_rows)) {
        LOG(ERROR) << "rewrite_full_row_lake: unexpected row number. expected=" << num_rows
                   << " real=" << read_chunk->num_rows();
        return Status::InternalError("rewrite_full_row_lake: unexpected row count");
    }
    itr->close();

    // The value columns are in upsert/physical row order, the SAME order the .upt key columns were
    // read in. Assert equal length so a key/value misalignment can never silently corrupt rows.
    if (!value_columns.empty() && value_columns[0] != nullptr && UNLIKELY(value_columns[0]->size() != num_rows)) {
        LOG(ERROR) << "rewrite_full_row_lake: value column row count " << value_columns[0]->size()
                   << " != .upt row count " << num_rows;
        return Status::InternalError("rewrite_full_row_lake: value/key row count mismatch");
    }

    WritableFileOptions wopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    if (!src.encryption_meta.empty()) {
        ASSIGN_OR_RETURN(wopts.encryption_info, KeyCache::instance().unwrap_encryption_meta(src.encryption_meta));
        dest->encryption_meta = src.encryption_meta;
    }
    ASSIGN_OR_RETURN(auto wfile, fs->new_writable_file(wopts, dest->path));

    auto schema = tschema->schema();
    auto chunk = ChunkFactory::new_chunk(*schema, num_rows);

    // Splice: key columns from the .upt read, value columns from the caller's masked merge.
    size_t key_column_index = 0;
    size_t value_column_index = 0;
    for (ColumnId i = 0, sz = tschema->num_columns(); i < sz; ++i) {
        if (value_column_id_set.count(i) > 0) {
            chunk->get_column_by_index(i).reset(std::move(value_columns[value_column_index]));
            ++value_column_index;
        } else {
            chunk->get_column_by_index(i).swap(read_chunk->get_column_by_index(key_column_index));
            ++key_column_index;
        }
    }

    // A CHAR column is stored zero-padded to its length, and a predicate probes the column's bloom filter and
    // bitmap index with the padded value. The values this load wrote were read back from its .upt segment, whose
    // decoder strips the padding, so restore it before the column writers build the pages and the indexes. It is
    // done in place, one column at a time, and only for non-NULL values: see pad_non_null_char_values().
    for (auto index : ChunkSchemaHelper::get_char_field_indexes(*schema)) {
        TRY_CATCH_BAD_ALLOC(
                pad_non_null_char_values(tschema, *schema->field(index), chunk->get_column_raw_ptr_by_index(index)));
    }
    TEST_SYNC_POINT_CALLBACK("SegmentRewriter::rewrite_full_row_lake:padded", chunk.get());

    // Write a complete segment file. All columns go through column writers here, so (like
    // rewrite_auto_increment_lake) the inline (sync) vector index build covers the whole schema, and a
    // JSON column's physical form is re-derived here from the table's own config.
    SegmentWriterOptions opts;
    opts.flat_json_config = flat_json_config;
    opts.vector_index_file_paths = std::move(vector_index_opts.file_paths);
    opts.defer_vector_index_build = vector_index_opts.defer_build;
    opts.vector_index_build_threshold = vector_index_opts.build_threshold;
    SegmentWriter writer(std::move(wfile), segment_id, tschema, opts);
    RETURN_IF_ERROR(writer.init());

    uint64_t index_size = 0;
    uint64_t segment_file_size;
    RETURN_IF_ERROR(writer.append_chunk(*chunk));
    RETURN_IF_ERROR(writer.finalize_columns(&index_size));
    TEST_ERROR_POINT("SegmentRewriter::rewrite_full_row_lake");
    RETURN_IF_ERROR(writer.finalize_footer(&segment_file_size));

    record_rewrite_vector_index_ids(writer, out_vector_index_ids);
    dest->size = segment_file_size;
    return Status::OK();
}

} // namespace starrocks
