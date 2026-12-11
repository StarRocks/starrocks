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

#include <fmt/format.h>

#include <optional>
#include <string_view>

#include "base/string/string_parser.hpp"
#include "base/uid_util.h"
#include "gen_cpp/Types_types.h" // for PUniqueId
#include "gen_cpp/lake_types.pb.h"
#include "gutil/strings/util.h"
#include "storage_primitive/lake_file_name.h"

namespace starrocks::lake {

constexpr static const int kTabletMetadataFilenameLength = 38;
constexpr static const int kTxnLogFilenameLength = 37;
constexpr static const int kTabletMetadataLockFilenameLength = 55;

constexpr static const int64 kInitialVersion = 1;

constexpr static const char* const kGCFileName = "GC.json";

inline std::string tablet_metadata_filename(int64_t tablet_id, int64_t version) {
    return fmt::format("{:016X}_{:016X}.meta", tablet_id, version);
}

// Version-1 metadata shared by every tablet of a partition, written when DDL sets
// enable_tablet_creation_optimization. Holds a plain TabletMetadataPB. Deliberately identical to
// tablet_metadata_filename(0, kInitialVersion): tablet id 0 is the "whole partition" sentinel, which
// version >= 2 reuses for the bundle file. Same name space, different formats -- see the format note
// on TabletManager::load_tablet_metadata_file_with_meter.
inline std::string tablet_initial_metadata_filename() {
    return tablet_metadata_filename(0, kInitialVersion);
}

inline std::string gen_delvec_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.delvec", txn_id, generate_uuid_string());
}

// Generate a filename for an Index Delta Group payload file.
// FORMAT: {txn_id}_{uuid}.idx — txn_id for traceability, uuid for uniqueness
// across retries of the same alter txn.
inline std::string gen_idx_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.idx", txn_id, generate_uuid_string());
}

// Generate filename for Lake Compaction Rows Mapper file (.lcrm)
// WHY: lcrm files are stored on remote storage (S3/HDFS) for parallel pk execution
// FORMAT: {txn_id}_{uuid}.lcrm
// - txn_id: Transaction ID for tracking and debugging
// - uuid: Ensures uniqueness to avoid conflicts in distributed environment
// DISTINCTION from .crm:
// - .lcrm: Remote storage, multi-node access, managed by metadata GC
// - .crm: Local disk, single-node access, deleted immediately after use
inline std::string gen_lcrm_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.lcrm", txn_id, generate_uuid_string());
}

inline std::string txn_log_filename(int64_t tablet_id, int64_t txn_id) {
    return fmt::format("{:016X}_{:016X}.log", tablet_id, txn_id);
}

inline std::string txn_log_filename(int64_t tablet_id, int64_t txn_id, const PUniqueId& load_id) {
    return fmt::format("{:016X}_{:016X}_{:016X}_{:016X}.log", tablet_id, txn_id, load_id.hi(), load_id.lo());
}

inline std::string txn_slog_filename(int64_t tablet_id, int64_t txn_id) {
    return fmt::format("{:016X}_{:016X}.slog", tablet_id, txn_id);
}

inline std::string txn_vlog_filename(int64_t tablet_id, int64_t version) {
    return fmt::format("{:016X}_{:016X}.vlog", tablet_id, version);
}

// The ordered statement group of a multi-statement version log. It is a separate file, never written over the
// legacy version log, and keeps the ".vlog" suffix and the tablet/version prefix so that name-based cleanup and
// parse_txn_vlog_filename() treat it as a version log.
inline std::string txn_vlog_group_filename(int64_t tablet_id, int64_t version) {
    return fmt::format("{:016X}_{:016X}.group.vlog", tablet_id, version);
}

inline std::string combined_txn_log_filename(int64_t txn_id) {
    return fmt::format("{:016X}.logs", txn_id);
}

inline int64_t parse_combined_txn_log_filename(std::string_view file_name) {
    constexpr static int kBase = 16;
    CHECK_EQ(21, file_name.size());
    StringParser::ParseResult res;
    auto txn_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    return txn_id;
}

inline std::string tablet_metadata_lock_filename(int64_t tablet_id, int64_t version, int64_t expire_time) {
    return fmt::format("{:016X}_{:016X}_{:016X}.lock", tablet_id, version, expire_time);
}

inline std::string gen_segment_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.dat", txn_id, generate_uuid_string());
}

// The vector index uid of a segment written before SegmentMetadataPB.segment_vector_index_uid
// existed. Such a segment's .vi files were named without a uid ("<segment_base>_<index_id>.vi"),
// so naming them by any uid points at a file that was never written. Tablet ids are never
// negative, so this value cannot collide with a recorded uid.
inline constexpr int64_t kLegacyVectorIndexUid = -1;

// Generate vector index filename from segment filename. The tablet_id disambiguates
// segments that share a physical file across tablets (file bundling), where the recorded
// segment filename is the shared bundle name and the offset alone is not on the read path;
// without it those tablets would collide on the same .vi path and overwrite each other.
// Non-bundled segments carry it too (redundant but keeps naming uniform, no special-casing).
// e.g. "0123_abcd.dat" + tablet 9 + index 123 -> "0123_abcd_9_123.vi"
// kLegacyVectorIndexUid yields the pre-uid name of a legacy segment:
// e.g. "0123_abcd.dat" + kLegacyVectorIndexUid + index 123 -> "0123_abcd_123.vi"
inline std::string gen_vector_index_filename(std::string_view segment_filename, int64_t tablet_id, int64_t index_id) {
    std::string_view base = segment_filename.ends_with(".dat") ? segment_filename.substr(0, segment_filename.size() - 4)
                                                               : segment_filename;
    if (tablet_id == kLegacyVectorIndexUid) {
        return fmt::format("{}_{}.vi", base, index_id);
    }
    return fmt::format("{}_{}_{}.vi", base, tablet_id, index_id);
}

// Compute the vector-index file path that sits next to a segment file in shared-data
// layout: split |segment_path| into directory + basename, compute the .vi filename
// from the basename, then re-join under the original directory.
//
//   "data/000_abcd.dat"  + tablet 9 + 0  -> "data/000_abcd_9_0.vi"
//   "/foo/bar/seg.dat"   + tablet 9 + 5  -> "/foo/bar/seg_9_5.vi"
//   "seg.dat"            + tablet 9 + 7  -> "seg_9_7.vi"            (no directory part)
//   "/seg.dat"           + tablet 9 + 1  -> "seg_9_1.vi"            (root-only directory)
inline std::string gen_vector_index_path_from_segment_path(std::string_view segment_path, int64_t tablet_id,
                                                           int64_t index_id) {
    const size_t last_slash = segment_path.find_last_of('/');
    std::string_view basename =
            (last_slash == std::string_view::npos) ? segment_path : segment_path.substr(last_slash + 1);
    std::string vi_filename = gen_vector_index_filename(basename, tablet_id, index_id);
    if (last_slash == std::string_view::npos) {
        return vi_filename;
    }
    std::string_view dir = segment_path.substr(0, last_slash);
    if (dir.empty()) {
        return vi_filename;
    }
    return fmt::format("{}/{}", dir, vi_filename);
}

// The per-segment unique id embedded in a persisted segment's .vi filenames
// (segment_vector_index_uid): its value is the id of the tablet that WROTE the segment, used purely
// as a unique key and carried verbatim across tablet split so every reader resolves the same .vi.
// The tablet writers and segment rewrite stamp it on every segment that records vector_index_ids.
// A segment written before the field existed has vector_index_ids but no uid, and its .vi files
// carry the pre-uid name; it resolves to kLegacyVectorIndexUid so every reader, rewrite, build and
// vacuum names those files as they were written. Rewriting the segment (compaction, partial update)
// moves it onto the uid naming.
inline int64_t resolve_segment_vector_index_uid(const SegmentMetadataPB& segment_meta) {
    return segment_meta.has_segment_vector_index_uid() ? segment_meta.segment_vector_index_uid()
                                                       : kLegacyVectorIndexUid;
}

// .vi filename for one index of a persisted (vector-indexed) segment, named by its recorded uid.
inline std::string gen_vector_index_filename_for_segment(const SegmentMetadataPB& segment_meta, int64_t index_id) {
    return gen_vector_index_filename(segment_meta.filename(), resolve_segment_vector_index_uid(segment_meta), index_id);
}

inline std::optional<int64_t> extract_txn_id_prefix(std::string_view file_name) {
    constexpr static int kBase = 16;
    if (UNLIKELY(file_name.size() < 17 || file_name[16] != '_')) {
        return {};
    }
    StringParser::ParseResult res;
    auto txn_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    if (UNLIKELY(res != StringParser::PARSE_SUCCESS)) {
        return {};
    }
    return txn_id;
}

// Helper function to extract uuid from filename, which is used in shared-data cross cluster migration
inline std::string extract_uuid_from(std::string_view file_name) {
    if (file_name.empty()) {
        return {};
    }

    const size_t dot_pos = file_name.find_last_of('.');
    if (dot_pos == std::string_view::npos) {
        return {};
    }

    std::string_view extension = file_name.substr(dot_pos);

    // sst file without a txn id: uuid.sst
    if (extension == ".sst" && !extract_txn_id_prefix(file_name).has_value()) {
        return std::string(file_name.substr(0, dot_pos));
    }

    // normal case：{:016x}_uuid.ext, with txn_id (16bit) as prefix
    constexpr size_t TXN_ID_LENGTH = 16;
    if (file_name.size() < TXN_ID_LENGTH + 2) {
        return {};
    }

    if (file_name[TXN_ID_LENGTH] != '_') {
        return {};
    }

    // check extension
    if (extension != ".dat" && extension != ".del" && extension != ".delvec" && extension != ".cols" &&
        extension != ".idx" && extension != ".sst") {
        return {};
    }

    const size_t uuid_start = TXN_ID_LENGTH + 1;
    const size_t uuid_length = dot_pos - uuid_start;

    // standard UUID format: 8-4-4-4-12 = 36 characters
    if (uuid_length != 36) {
        LOG(WARNING) << "Invalid UUID length: " << uuid_length << " in file: " << file_name;
        return {};
    }

    return std::string(file_name.substr(uuid_start, uuid_length));
}

// Helper function to generate a new filename from old filename, which is used in shared-data cross cluster migration
inline std::string gen_filename_from(int64_t txn_id, std::string_view old_file_name) {
    if (is_sst(old_file_name) && !extract_txn_id_prefix(old_file_name).has_value()) {
        // an sst file without a txn id keeps its name unchanged
        return std::string(old_file_name);
    }

    if (UNLIKELY(!is_segment(old_file_name) && !is_del(old_file_name) && !is_delvec(old_file_name) &&
                 !is_cols(old_file_name) && !is_idx(old_file_name) && !is_sst(old_file_name))) {
        // not a valid file
        return {};
    }

    auto uuid = extract_uuid_from(old_file_name);
    if (UNLIKELY(uuid.empty())) {
        return {};
    }

    size_t dot_pos = old_file_name.find_last_of('.');
    std::string_view extension = std::string_view(old_file_name).substr(dot_pos);
    return fmt::format("{:016x}_{}{}", txn_id, uuid, extension);
}

inline std::string gen_cols_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.cols", txn_id, generate_uuid_string());
}

inline std::string gen_del_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.del", txn_id, generate_uuid_string());
}

// A persistent-index sstable written by a load or compaction transaction: {txn_id}_{uuid}.sst. Like the segments
// it indexes, nothing but that transaction's txn log references it before the publish, so the txn-id prefix lets
// full vacuum reclaim it once the transaction has finished and no metadata references it.
inline std::string gen_sst_filename(int64_t txn_id) {
    return fmt::format("{:016x}_{}.sst", txn_id, generate_uuid_string());
}

// A persistent-index sstable built from the index itself (memtable flush, index compaction): {uuid}.sst. It may
// first be referenced by the metadata of a later publish than the one that built it, so no txn id bounds its
// lifetime, and full vacuum never deletes a file named this way.
inline std::string gen_sst_filename() {
    return fmt::format("{}.sst", generate_uuid_string());
}

inline std::string schema_filename(int64_t schema_id) {
    return fmt::format("SCHEMA_{:016X}", schema_id);
}

// Return value: <tablet id, tablet version>
inline std::pair<int64_t, int64_t> parse_tablet_metadata_filename(std::string_view file_name) {
    constexpr static int kBase = 16;
    CHECK_EQ(kTabletMetadataFilenameLength, file_name.size()) << file_name;
    StringParser::ParseResult res;
    auto tablet_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    auto version = StringParser::string_to_int<int64_t>(file_name.data() + 17, 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    return {tablet_id, version};
}

// Return value: <tablet id, txn id>
inline std::pair<int64_t, int64_t> parse_txn_log_filename(std::string_view file_name) {
    constexpr static int kBase = 16;
    StringParser::ParseResult res;
    auto tablet_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    auto txn_id = StringParser::string_to_int<int64_t>(file_name.data() + 17, 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    return {tablet_id, txn_id};
}

inline std::pair<int64_t, int64_t> parse_txn_slog_filename(std::string_view file_name) {
    constexpr static int kBase = 16;
    StringParser::ParseResult res;
    auto tablet_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    auto txn_id = StringParser::string_to_int<int64_t>(file_name.data() + 17, 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    return {tablet_id, txn_id};
}

// Return value: <tablet id, version number>
inline std::pair<int64_t, int64_t> parse_txn_vlog_filename(std::string_view file_name) {
    constexpr static int kBase = 16;
    StringParser::ParseResult res;
    auto tablet_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    auto version = StringParser::string_to_int<int64_t>(file_name.data() + 17, 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    return {tablet_id, version};
}

// Return value: <tablet id, version, expire time>
inline std::tuple<int64_t, int64_t, int64_t> parse_tablet_metadata_lock_filename(std::string_view file_name) {
    constexpr static int kBase = 16;
    CHECK_EQ(kTabletMetadataLockFilenameLength, file_name.size()) << file_name;
    StringParser::ParseResult res;
    auto tablet_id = StringParser::string_to_int<int64_t>(file_name.data(), 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    auto version = StringParser::string_to_int<int64_t>(file_name.data() + 17, 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    auto expire_time = StringParser::string_to_int<int64_t>(file_name.data() + 34, 16, kBase, &res);
    CHECK_EQ(StringParser::PARSE_SUCCESS, res) << file_name;
    return std::make_tuple(tablet_id, version, expire_time);
}

inline std::string_view basename(std::string_view path) {
    return path.substr(path.find_last_of('/') + 1);
}

// get prefix name
inline std::string_view prefix_name(std::string_view path) {
    auto pos = path.find_last_of('/');
    if (pos == std::string_view::npos) {
        return path;
    }
    return path.substr(0, pos);
}

} // namespace starrocks::lake
