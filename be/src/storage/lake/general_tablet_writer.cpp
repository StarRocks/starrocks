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

#include "storage/lake/general_tablet_writer.h"

#include <fmt/format.h>

#include <cerrno>
#include <cstdlib>
#include <limits>
#include <unordered_map>

#include "column/chunk.h"
#include "column/serde/column_array_serde.h"
#include "common/config_compaction_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_vector_index_fwd.h"
#include "common/thread/threadpool.h"
#include "fs/bundle_file.h"
#include "fs/fs_util.h"
#include "platform/key_cache.h"
#include "runtime/current_thread.h"
#include "storage/index/vector/vector_index_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/vacuum.h"
#include "storage/lake/vector_index_utils.h"
#include "storage/rowset/segment_writer.h"

namespace starrocks::lake {

// async/sync is a table-level setting (every vector index on a given schema shares the
// same index_build_mode). Returning bool from "any vector index has async mode" is
// equivalent to "the table is in async mode" for this purpose.
bool has_async_vector_index(const TabletSchemaCSPtr& schema) {
    for (uint32_t i = 0; i < schema->num_columns(); ++i) {
        const auto& column = schema->column(i);
        if (!schema->has_index(column.unique_id(), IndexType::VECTOR)) {
            continue;
        }
        std::unordered_map<IndexType, TabletIndex> tablet_index;
        if (!schema->get_indexes_for_column(column.unique_id(), &tablet_index).ok()) {
            continue;
        }
        auto it = tablet_index.find(IndexType::VECTOR);
        if (it == tablet_index.end()) {
            continue;
        }
        const auto& props = it->second.common_properties();
        auto mode_it = props.find("index_build_mode");
        if (mode_it != props.end() && mode_it->second == "async") {
            return true;
        }
    }
    return false;
}

uint32_t get_vector_index_build_threshold(const TabletSchemaCSPtr& schema) {
    for (uint32_t i = 0; i < schema->num_columns(); ++i) {
        const auto& column = schema->column(i);
        if (!schema->has_index(column.unique_id(), IndexType::VECTOR)) {
            continue;
        }
        std::unordered_map<IndexType, TabletIndex> tablet_index;
        if (!schema->get_indexes_for_column(column.unique_id(), &tablet_index).ok()) {
            continue;
        }
        auto it = tablet_index.find(IndexType::VECTOR);
        if (it == tablet_index.end()) {
            continue;
        }
        // Single source of truth shared with the inline build path so async and sync resolve
        // the same threshold, including the IVFPQ nlist floor.
        return resolve_vector_index_build_threshold(it->second);
    }
    return config::config_vector_index_default_build_threshold;
}

// For each column with a vector index, resolve a full segment-level path for the
// upcoming .vi file and stash it in |opts.vector_index_file_paths|. The SegmentWriter
// picks these up to direct tenann's writer at object storage.
//
// Errors from schema lookups are surfaced; silently skipping them would leave the
// map empty and make SegmentWriter fall back to the IndexDescriptor-based path,
// which in shared-data mode is not reachable via the location provider.
Status fill_vector_index_file_paths(const TabletSchemaCSPtr& schema, int64_t tablet_id, std::string_view segment_name,
                                    TabletManager* tablet_mgr, LocationProvider* location_provider, FileSystem* fs,
                                    SegmentWriterOptions& opts) {
    for (uint32_t i = 0; i < schema->num_columns(); ++i) {
        const auto& column = schema->column(i);
        if (!schema->has_index(column.unique_id(), IndexType::VECTOR)) {
            continue;
        }
        std::unordered_map<IndexType, TabletIndex> tablet_index;
        RETURN_IF_ERROR(schema->get_indexes_for_column(column.unique_id(), &tablet_index));
        auto it = tablet_index.find(IndexType::VECTOR);
        if (it == tablet_index.end()) {
            return Status::InternalError(
                    fmt::format("schema reports VECTOR index on column uid={} but get_indexes_for_column returned none",
                                column.unique_id()));
        }
        int64_t index_id = it->second.index_id();
        std::string vi_name = gen_vector_index_filename(segment_name, tablet_id, index_id);
        std::string full_path;
        if (location_provider && fs) {
            full_path = location_provider->segment_location(tablet_id, vi_name);
        } else {
            full_path = tablet_mgr->segment_location(tablet_id, vi_name);
        }
        opts.vector_index_file_paths[index_id] = std::move(full_path);
    }
    return Status::OK();
}

void collect_writer_stats(OlapWriterStatistics& writer_stats, SegmentWriter* segment_writer) {
    if (segment_writer == nullptr) {
        return;
    }
    auto stats_or = segment_writer->get_numeric_statistics();
    if (!stats_or.ok()) {
        VLOG(3) << "failed to get statistics: " << stats_or.status();
        return;
    }

    std::unique_ptr<io::NumericStatistics> stats = std::move(stats_or).value();
    for (int64_t i = 0, sz = (stats ? stats->size() : 0); i < sz; ++i) {
        auto&& name = stats->name(i);
        auto&& value = stats->value(i);
        if (name == kBytesWriteRemote) {
            writer_stats.bytes_write_remote += value;
        } else if (name == kIONsWriteRemote) {
            writer_stats.write_remote_ns += value;
        }
    }
}

HorizontalGeneralTabletWriter::HorizontalGeneralTabletWriter(TabletManager* tablet_mgr, int64_t tablet_id,
                                                             std::shared_ptr<const TabletSchema> schema, int64_t txn_id,
                                                             bool is_compaction, ThreadPool* flush_pool,
                                                             BundleWritableFileContext* bundle_file_context,
                                                             GlobalDictByNameMaps* global_dicts)
        : TabletWriter(tablet_mgr, tablet_id, std::move(schema), txn_id, is_compaction, flush_pool),
          _bundle_file_context(bundle_file_context),
          _global_dicts(global_dicts) {}

HorizontalGeneralTabletWriter::~HorizontalGeneralTabletWriter() = default;

// To developers: Do NOT perform any I/O in this method, because this method may be invoked
// in a bthread.
Status HorizontalGeneralTabletWriter::open() {
    return Status::OK();
}

Status HorizontalGeneralTabletWriter::write(const starrocks::Chunk& data, SegmentPB* segment, bool eos) {
    if (_seg_writer == nullptr ||
        (_auto_flush && (_seg_writer->estimate_segment_size() >= config::max_segment_file_size ||
                         _seg_writer->num_rows_written() + data.num_rows() >= INT32_MAX /*TODO: configurable*/))) {
        RETURN_IF_ERROR(flush_segment_writer(segment));
        RETURN_IF_ERROR(reset_segment_writer(eos));
    }
    RETURN_IF_ERROR(_seg_writer->append_chunk(data));
    _num_rows += data.num_rows();
    return Status::OK();
}

Status HorizontalGeneralTabletWriter::flush(SegmentPB* segment) {
    return flush_segment_writer(segment);
}

Status HorizontalGeneralTabletWriter::finish(SegmentPB* segment) {
    RETURN_IF_ERROR(flush_segment_writer(segment));
    _finished = true;
    return Status::OK();
}

void HorizontalGeneralTabletWriter::close() {
    if (!_finished && !(_segments.empty() && _dels.empty() && _ssts.empty() && _del_ssts.empty())) {
        std::vector<std::string> full_paths_to_delete;
        full_paths_to_delete.reserve(_segments.size() + _dels.size() + _ssts.size() + _del_ssts.size());
        for (const auto& f : _segments) {
            std::string path;
            if (_location_provider) {
                path = _location_provider->segment_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->segment_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        for (const auto& f : _dels) {
            std::string path;
            if (_location_provider) {
                path = _location_provider->del_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->del_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        for (const auto& f : _ssts) {
            std::string path;
            if (_location_provider) {
                path = _location_provider->sst_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->sst_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        // Pre-built tombstone sstables live at sst_location like _ssts. Del files below the SST threshold
        // append an empty FileInfo placeholder to stay aligned with _dels, so skip empty paths.
        for (const auto& f : _del_ssts) {
            if (f.path.empty()) {
                continue;
            }
            std::string path;
            if (_location_provider) {
                path = _location_provider->sst_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->sst_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        delete_files_async(std::move(full_paths_to_delete));
    }
    _segments.clear();
    _dels.clear();
    _ssts.clear();
    _del_ssts.clear();
}

StatusOr<std::unique_ptr<TabletWriter>> HorizontalGeneralTabletWriter::clone() const {
    auto writer =
            std::make_unique<HorizontalGeneralTabletWriter>(_tablet_mgr, _tablet_id, _schema, _txn_id, _is_compaction,
                                                            _flush_pool, _bundle_file_context, _global_dicts);
    RETURN_IF_ERROR(writer->open());
    writer->set_auto_flush(auto_flush());
    writer->set_flat_json_config(_flat_json_config);
    // Propagate the force-inline flag: spilled sorted schema changes merge through cloned writers
    // (LoadSpillPipelineMergeIterator). Without this, clones default to false and defer .vi building
    // even though the schema-change job stamped the shadow tablets' vibv as already built, so the
    // existing rows would publish without inline-built vector files and never get rescheduled.
    if (_force_build_vector_index_inline) {
        writer->force_set_build_vector_index_inline();
    }
    return writer;
}

Status HorizontalGeneralTabletWriter::reset_segment_writer(bool eos) {
    DCHECK(_schema != nullptr);
    auto name = gen_segment_filename(_txn_id);
    SegmentWriterOptions opts;
    opts.is_compaction = _is_compaction;
    opts.vector_index_build_threshold = get_vector_index_build_threshold(_schema);

<<<<<<< HEAD
    // The table's flat_json.* settings come from whoever created this writer and knows them
    // authoritatively (see TabletWriter::set_flat_json_config): a load carries them in its open
    // request, compaction / schema change / spark load take them from the version-pinned metadata
    // of their VersionedTablet. They are deliberately NOT read from the tablet metadata cache: a
    // cache miss would silently hand the segment to the be.conf globals, which happened on every
    // cold write (a restarted node, an evicted entry, and every first write under
    // light_weight_tablet_creation). Without a config SegmentWriter follows the globals, which is
    // exactly what a table that sets no flat_json.* property asks for.
    if (_flat_json_config != nullptr) {
        opts.flat_json_config = _flat_json_config;
=======
    // A cache miss here is read as "this table set no flat_json properties", so the segment is
    // written with the be.conf globals instead of the table's own settings. Left as is, on purpose:
    //
    //   * The load path genuinely has no metadata to read. DeltaWriterImpl carries neither a
    //     metadata nor a version, and its schema comes from TabletSchemaService::get_schema_for_load
    //     (schema cache, then an FE RPC), not from a tablet metadata.
    //   * There is no "latest, and fetch it if absent" accessor. Every get_tablet_metadata overload
    //     takes a version; without one the only route is list_tablet_metadata, which its own comment
    //     calls "The most expensive way!". Fetching by version does not populate the latest-metadata
    //     cache key either -- only cache_tablet_metadata() on publish does -- so a fetch-on-miss here
    //     would LIST once per load, not once per cold tablet.
    //   * The window is self-healing and costs no correctness. Only a table that sets flat_json.*
    //     differing from the globals is affected at all; the rows are written and read correctly
    //     either way, and compaction rewrites the segment from version-pinned metadata
    //     (tablet_merger.cpp, update_manager.cpp), restoring the table's own shape.
    //
    // Closing it properly needs a table-level config cache with its own invalidation, which is a
    // larger change than the window justifies. Measured: a table with flat_json.enable=false gets a
    // flattened segment on a cold write, queries over the mixed table stay correct, and
    // ALTER TABLE ... COMPACT returns it to the unflattened shape.
    if (auto metadata = _tablet_mgr->get_latest_cached_tablet_metadata(_tablet_id);
        metadata && metadata->has_flat_json_config()) {
        opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        opts.flat_json_config->update(metadata->flat_json_config());
>>>>>>> 776590ca08f... [BugFix] Read a lake column-mode partial update's flat JSON config from the publish metadata (#62374)
    }

    opts.global_dicts = _global_dicts;

    // Shadow-tablet schema-change conversion forces inline .vi (so async-mode ADD indexes
    // existing data during the rewrite); other write paths honor index_build_mode.
    opts.defer_vector_index_build = has_async_vector_index(_schema) && !_force_build_vector_index_inline;

    WritableFileOptions wopts;
    if (config::enable_transparent_data_encryption) {
        ASSIGN_OR_RETURN(auto pair, KeyCache::instance().create_encryption_meta_pair_using_current_kek());
        wopts.encryption_info = pair.info;
        opts.encryption_meta = std::move(pair.encryption_meta);
    }
    std::unique_ptr<WritableFile> of;
    auto create_file_fn = [&]() {
        if (_location_provider && _fs) {
            return _fs->new_writable_file(wopts, _location_provider->segment_location(_tablet_id, name));
        } else {
            return fs::new_writable_file(wopts, _tablet_mgr->segment_location(_tablet_id, name));
        }
    };
    bool is_bundle = _bundle_file_context != nullptr && _segments.empty() && eos;
    if (is_bundle) {
        // If this is the first data file writer and it is the end of stream,
        // then we will create a shared file for this segment writer.
        RETURN_IF_ERROR(_bundle_file_context->try_create_bundle_file(create_file_fn));
        of = std::make_unique<BundleWritableFile>(_bundle_file_context, wopts.encryption_info);
        // Bundle segments share one physical file across the partition's tablets, so the .vi
        // path must derive from the shared bundle filename (what metadata records) -- not the
        // independent `name`. gen_vector_index_filename adds this tablet's id so tablets sharing
        // the bundle get distinct .vi files instead of overwriting each other.
        RETURN_IF_ERROR(fill_vector_index_file_paths(_schema, _tablet_id, basename(_bundle_file_context->filename()),
                                                     _tablet_mgr, _location_provider.get(), _fs.get(), opts));
        // Async mode defers the build to the lake build task (no inline write into the bundle
        // path); sync mode builds the .vi inline now, which the unambiguous naming makes safe.
        if (opts.defer_vector_index_build) {
            opts.skip_vector_index = true;
        }
    } else {
        ASSIGN_OR_RETURN(of, create_file_fn());
        RETURN_IF_ERROR(fill_vector_index_file_paths(_schema, _tablet_id, name, _tablet_mgr, _location_provider.get(),
                                                     _fs.get(), opts));
    }

    auto w = std::make_unique<SegmentWriter>(std::move(of), _seg_id++, _schema, opts);
    RETURN_IF_ERROR(w->init());
    _seg_writer = std::move(w);
    return Status::OK();
}

void HorizontalGeneralTabletWriter::record_segment_vector_index_ids(SegmentFileInfo& segment_file_info,
                                                                    SegmentWriter* seg_writer) const {
    // Record which vector indexes need a .vi file for this segment. Shared by the duplicate-key
    // flush path and the primary-key override (HorizontalPkTabletWriter) so the two cannot
    // silently diverge: the PK override previously omitted this, dropping vector index builds
    // for shared-data primary-key tables.
    if (seg_writer->defer_vector_index_build()) {
        // Async: only skip segments below the deferred-build threshold. Bundle-file segments are
        // supported now -- their .vi is named per-tablet (gen_vector_index_filename includes the
        // tablet id) and built by the deferred task from this tablet's bundle slice.
        if (segment_file_info.num_rows < seg_writer->vector_index_build_threshold()) {
            return;
        }
    } else if (!seg_writer->has_vector_index_written()) {
        // Sync: record only when .vi files were actually produced inline.
        return;
    }
    for (const auto& [index_id, _] : seg_writer->vector_index_file_paths()) {
        segment_file_info.vector_index_ids.push_back(index_id);
    }
    // Record the tablet id that produced these .vi files (fill_vector_index_file_paths embeds it
    // in the filename); readers must use this recorded id, not their own, so a segment shared
    // across tablets after a split resolves the same .vi.
    if (!segment_file_info.vector_index_ids.empty()) {
        segment_file_info.segment_vector_index_uid = _tablet_id;
    }
}

Status HorizontalGeneralTabletWriter::flush_segment_writer(SegmentPB* segment) {
    if (_seg_writer != nullptr) {
        uint64_t segment_size = 0;
        uint64_t index_size = 0;
        uint64_t footer_position = 0;
        RETURN_IF_ERROR(_seg_writer->finalize(&segment_size, &index_size, &footer_position));
        SegmentFileInfo& segment_file_info = _segments.emplace_back();
        const std::string& segment_path = _seg_writer->segment_path();
        segment_file_info.path = std::string(basename(segment_path));
        segment_file_info.size = segment_size;
        segment_file_info.encryption_meta = _seg_writer->encryption_meta();
        if (_seg_writer->bundle_file_offset() >= 0) {
            // This is a bundle data file.
            segment_file_info.bundle_file_offset = _seg_writer->bundle_file_offset();
        }
        _seg_writer->write_sort_key_fields_to(segment_file_info);
        segment_file_info.num_rows = _seg_writer->num_rows();
        record_segment_vector_index_ids(segment_file_info, _seg_writer.get());
        _data_size += segment_size;
        collect_writer_stats(_stats, _seg_writer.get());
        _stats.segment_count++;
        if (segment) {
            segment->set_data_size(segment_size);
            segment->set_index_size(index_size);
            segment->set_path(segment_path);
            segment->set_encryption_meta(_seg_writer->encryption_meta());
        }
        check_global_dict(_seg_writer.get());
        _seg_writer.reset();
    }
    return Status::OK();
}

VerticalGeneralTabletWriter::VerticalGeneralTabletWriter(TabletManager* tablet_mgr, int64_t tablet_id,
                                                         std::shared_ptr<const TabletSchema> schema, int64_t txn_id,
                                                         uint32_t max_rows_per_segment, bool is_compaction,
                                                         ThreadPool* flush_pool)
        : TabletWriter(tablet_mgr, tablet_id, std::move(schema), txn_id, is_compaction, flush_pool),
          _max_rows_per_segment(max_rows_per_segment) {}

VerticalGeneralTabletWriter::~VerticalGeneralTabletWriter() {
    auto st = wait_futures_finish();
    if (!st.ok()) {
        LOG(WARNING) << "Fail to finalize segment, tablet_id: " << _tablet_id << ", txn_id: " << _txn_id
                     << ", status:" << st;
    }
}

// To developers: Do NOT perform any I/O in this method, because this method may be invoked
// in a bthread.
Status VerticalGeneralTabletWriter::open() {
    if (_flush_pool != nullptr) {
        // Use CONCURRENT mode to ensure segments can finalize in parallel
        _segment_writer_finalize_token =
                std::make_unique<ConcurrencyLimitedThreadPoolToken>(_flush_pool, _flush_pool->max_threads() * 2);
    }
    return Status::OK();
}

Status VerticalGeneralTabletWriter::write_columns(const Chunk& data, const std::vector<uint32_t>& column_indexes,
                                                  bool is_key) {
    const size_t chunk_num_rows = data.num_rows();
    if (_segment_writers.empty()) {
        DCHECK(is_key);
        auto segment_writer = create_segment_writer(column_indexes, is_key);
        if (!segment_writer.ok()) return segment_writer.status();
        _segment_writers.emplace_back(std::move(segment_writer).value());
        _current_writer_index = 0;
        RETURN_IF_ERROR(_segment_writers[_current_writer_index]->append_chunk(data));
    } else if (is_key) {
        // key columns
        if (_segment_writers[_current_writer_index]->num_rows_written() + chunk_num_rows >= _max_rows_per_segment) {
            RETURN_IF_ERROR(flush_columns(_segment_writers[_current_writer_index]));
            auto segment_writer = create_segment_writer(column_indexes, is_key);
            if (!segment_writer.ok()) return segment_writer.status();
            _segment_writers.emplace_back(std::move(segment_writer).value());
            ++_current_writer_index;
        }
        RETURN_IF_ERROR(_segment_writers[_current_writer_index]->append_chunk(data));
    } else {
        // non key columns
        uint32_t num_rows_written = _segment_writers[_current_writer_index]->num_rows_written();
        uint32_t segment_num_rows = _segment_writers[_current_writer_index]->num_rows();
        DCHECK_LE(num_rows_written, segment_num_rows);

        if (_current_writer_index == 0 && num_rows_written == 0) {
            RETURN_IF_ERROR(_segment_writers[_current_writer_index]->init(column_indexes, is_key));
        }

        if (num_rows_written + chunk_num_rows <= segment_num_rows) {
            RETURN_IF_ERROR(_segment_writers[_current_writer_index]->append_chunk(data));
        } else {
            // split into multi chunks and write into multi segments
            auto write_chunk = data.clone_empty();
            size_t num_left_rows = chunk_num_rows;
            size_t offset = 0;
            while (num_left_rows > 0) {
                if (segment_num_rows == num_rows_written) {
                    RETURN_IF_ERROR(flush_columns(_segment_writers[_current_writer_index]));
                    ++_current_writer_index;
                    RETURN_IF_ERROR(_segment_writers[_current_writer_index]->init(column_indexes, is_key));
                    num_rows_written = _segment_writers[_current_writer_index]->num_rows_written();
                    segment_num_rows = _segment_writers[_current_writer_index]->num_rows();
                }

                size_t write_size = segment_num_rows - num_rows_written;
                if (write_size > num_left_rows) {
                    write_size = num_left_rows;
                }
                write_chunk->append(data, offset, write_size);
                RETURN_IF_ERROR(_segment_writers[_current_writer_index]->append_chunk(*write_chunk));
                write_chunk->reset();
                num_left_rows -= write_size;
                offset += write_size;
                num_rows_written = _segment_writers[_current_writer_index]->num_rows_written();
            }
            DCHECK_EQ(0, num_left_rows);
            DCHECK_EQ(offset, chunk_num_rows);
        }
    }

    if (is_key) {
        _num_rows += chunk_num_rows;
    }
    return Status::OK();
}

Status VerticalGeneralTabletWriter::flush(SegmentPB* segment) {
    return Status::OK();
}

Status VerticalGeneralTabletWriter::flush_columns() {
    if (_segment_writers.empty()) {
        return Status::OK();
    }

    DCHECK(_segment_writers[_current_writer_index]);
    RETURN_IF_ERROR(flush_columns(_segment_writers[_current_writer_index]));
    _current_writer_index = 0;

    if (_segment_writer_finalize_token != nullptr) {
        return wait_futures_finish();
    }
    return Status::OK();
}

Status VerticalGeneralTabletWriter::finish(SegmentPB* segment) {
    for (auto& segment_writer : _segment_writers) {
        uint64_t segment_size = 0;
        uint64_t footer_position = 0;
        RETURN_IF_ERROR(segment_writer->finalize_footer(&segment_size, &footer_position));
        SegmentFileInfo& segment_file_info = _segments.emplace_back();
        const std::string& segment_path = segment_writer->segment_path();
        segment_file_info.path = std::string(basename(segment_path));
        segment_file_info.size = segment_size;
        segment_file_info.encryption_meta = segment_writer->encryption_meta();
        segment_writer->write_sort_key_fields_to(segment_file_info);
        segment_file_info.num_rows = segment_writer->num_rows();
        // Record which vector indexes need .vi files
        if (segment_writer->defer_vector_index_build()) {
            // async mode: only record when segment has enough rows to meet threshold
            if (segment_file_info.num_rows >= segment_writer->vector_index_build_threshold()) {
                for (const auto& [index_id, _] : segment_writer->vector_index_file_paths()) {
                    segment_file_info.vector_index_ids.push_back(index_id);
                }
            }
        } else {
            // Sync mode: record vector index IDs only when .vi files were actually produced.
            if (segment_writer->has_vector_index_written()) {
                for (const auto& [index_id, _] : segment_writer->vector_index_file_paths()) {
                    segment_file_info.vector_index_ids.push_back(index_id);
                }
            }
        }
        // Record the owning tablet id for .vi naming, mirroring record_segment_vector_index_ids.
        if (!segment_file_info.vector_index_ids.empty()) {
            segment_file_info.segment_vector_index_uid = _tablet_id;
        }
        _data_size += segment_size;
        collect_writer_stats(_stats, segment_writer.get());
        _stats.segment_count++;
        segment_writer.reset();
    }
    _segment_writers.clear();
    if (_segment_writer_finalize_token != nullptr) {
        _segment_writer_finalize_token.reset();
    }
    _finished = true;
    return Status::OK();
}

void VerticalGeneralTabletWriter::close() {
    if (!_finished && !(_segments.empty() && _dels.empty() && _ssts.empty() && _del_ssts.empty())) {
        std::vector<std::string> full_paths_to_delete;
        full_paths_to_delete.reserve(_segments.size() + _dels.size() + _ssts.size() + _del_ssts.size());
        for (const auto& f : _segments) {
            std::string path;
            if (_location_provider) {
                path = _location_provider->segment_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->segment_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        for (const auto& f : _dels) {
            std::string path;
            if (_location_provider) {
                path = _location_provider->del_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->del_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        for (const auto& f : _ssts) {
            std::string path;
            if (_location_provider) {
                path = _location_provider->sst_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->sst_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        // Tombstone sstables live at sst_location like _ssts; skip empty-path placeholders (see the
        // horizontal writer). Always empty for the vertical (non-PK) writer, kept for symmetry.
        for (const auto& f : _del_ssts) {
            if (f.path.empty()) {
                continue;
            }
            std::string path;
            if (_location_provider) {
                path = _location_provider->sst_location(_tablet_id, f.path);
            } else {
                path = _tablet_mgr->sst_location(_tablet_id, f.path);
            }
            full_paths_to_delete.emplace_back(path);
        }
        delete_files_async(std::move(full_paths_to_delete));
    }
    _segments.clear();
    _dels.clear();
    _ssts.clear();
    _del_ssts.clear();
}

StatusOr<std::shared_ptr<SegmentWriter>> VerticalGeneralTabletWriter::create_segment_writer(
        const std::vector<uint32_t>& column_indexes, bool is_key) {
    DCHECK(_schema != nullptr);
    auto name = gen_segment_filename(_txn_id);
    SegmentWriterOptions opts;
    opts.is_compaction = _is_compaction;
    opts.vector_index_build_threshold = get_vector_index_build_threshold(_schema);

<<<<<<< HEAD
    // See HorizontalGeneralTabletWriter::reset_segment_writer: the config comes from the writer's
    // creator, never from the tablet metadata cache.
    if (_flat_json_config != nullptr) {
        opts.flat_json_config = _flat_json_config;
=======
    // A cache miss here is read as "this table set no flat_json properties", so the segment is
    // written with the be.conf globals instead of the table's own settings. Left as is, on purpose:
    //
    //   * The load path genuinely has no metadata to read. DeltaWriterImpl carries neither a
    //     metadata nor a version, and its schema comes from TabletSchemaService::get_schema_for_load
    //     (schema cache, then an FE RPC), not from a tablet metadata.
    //   * There is no "latest, and fetch it if absent" accessor. Every get_tablet_metadata overload
    //     takes a version; without one the only route is list_tablet_metadata, which its own comment
    //     calls "The most expensive way!". Fetching by version does not populate the latest-metadata
    //     cache key either -- only cache_tablet_metadata() on publish does -- so a fetch-on-miss here
    //     would LIST once per load, not once per cold tablet.
    //   * The window is self-healing and costs no correctness. Only a table that sets flat_json.*
    //     differing from the globals is affected at all; the rows are written and read correctly
    //     either way, and compaction rewrites the segment from version-pinned metadata
    //     (tablet_merger.cpp, update_manager.cpp), restoring the table's own shape.
    //
    // Closing it properly needs a table-level config cache with its own invalidation, which is a
    // larger change than the window justifies. Measured: a table with flat_json.enable=false gets a
    // flattened segment on a cold write, queries over the mixed table stay correct, and
    // ALTER TABLE ... COMPACT returns it to the unflattened shape.
    if (auto metadata = _tablet_mgr->get_latest_cached_tablet_metadata(_tablet_id);
        metadata && metadata->has_flat_json_config()) {
        opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        opts.flat_json_config->update(metadata->flat_json_config());
>>>>>>> 776590ca08f... [BugFix] Read a lake column-mode partial update's flat JSON config from the publish metadata (#62374)
    }

    WritableFileOptions wopts;
    if (config::enable_transparent_data_encryption) {
        ASSIGN_OR_RETURN(auto pair, KeyCache::instance().create_encryption_meta_pair_using_current_kek());
        wopts.encryption_info = pair.info;
        opts.encryption_meta = std::move(pair.encryption_meta);
    }
    std::unique_ptr<WritableFile> of;
    if (_location_provider && _fs) {
        ASSIGN_OR_RETURN(of, _fs->new_writable_file(wopts, _location_provider->segment_location(_tablet_id, name)));
    } else {
        ASSIGN_OR_RETURN(of, fs::new_writable_file(wopts, _tablet_mgr->segment_location(_tablet_id, name)));
    }

    RETURN_IF_ERROR(fill_vector_index_file_paths(_schema, _tablet_id, name, _tablet_mgr, _location_provider.get(),
                                                 _fs.get(), opts));
    // Shadow-tablet schema-change conversion forces inline .vi (so async-mode ADD indexes
    // existing data during the rewrite); other write paths honor index_build_mode.
    opts.defer_vector_index_build = has_async_vector_index(_schema) && !_force_build_vector_index_inline;

    auto w = std::make_shared<SegmentWriter>(std::move(of), _seg_id++, _schema, opts);
    RETURN_IF_ERROR(w->init(column_indexes, is_key));
    return w;
}

Status VerticalGeneralTabletWriter::flush_columns(const std::shared_ptr<SegmentWriter>& segment_writer) {
    if (_segment_writer_finalize_token != nullptr) {
        auto status = check_futures();
        if (!status.ok()) {
            return status;
        }
        auto mem_tracker = tls_thread_status.mem_tracker();
        auto task = std::make_shared<std::packaged_task<Status()>>([segment_writer, mem_tracker]() {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(mem_tracker);
            uint64_t index_size = 0;
            return segment_writer->finalize_columns(&index_size);
        });
        auto packaged_func = [task]() { (*task)(); };
        auto timeout_deadline =
                std::chrono::system_clock::now() + std::chrono::milliseconds(kDefaultTimeoutForAsyncWriteSegment);
        auto st = _segment_writer_finalize_token->submit_func(std::move(packaged_func), timeout_deadline);
        if (!st.ok()) {
            LOG(WARNING) << "Fail to submit segment writer finalizing task to thread pool, " << st;
            return st;
        }
        _futures.push_back(task->get_future());
    } else {
        uint64_t index_size = 0;
        RETURN_IF_ERROR(segment_writer->finalize_columns(&index_size));
    }
    return Status::OK();
}

template <typename R>
bool is_ready(std::future<R> const& f) {
    return f.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
}

Status VerticalGeneralTabletWriter::check_futures() {
    for (auto it = _futures.begin(); it != _futures.end();) {
        if (is_ready(*it)) {
            auto st = it->get();
            if (!st.ok()) {
                LOG(WARNING) << "Segment flushing task resulted in error: " << st;
                return st;
            }
            it = _futures.erase(it);
        } else {
            ++it;
        }
    }
    return Status::OK();
}

Status VerticalGeneralTabletWriter::wait_futures_finish() {
    Status ret = Status::OK();
    for (auto& future : _futures) {
        if (auto st = future.get(); !st.ok()) {
            VLOG(3) << "Fail to finalize segment, " << st;
            ret.update(st);
        }
    }
    _futures.clear();
    return ret;
}

} // namespace starrocks::lake
