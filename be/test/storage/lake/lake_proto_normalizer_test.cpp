// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/lake/lake_proto_normalizer.h"

#include <gtest/gtest.h>

#include "testutil/assert.h"

namespace starrocks::lake {

// ---- before_save: structured -> legacy dual-write -----------------------------------------------

TEST(LakeProtoNormalizerTest, before_save_fills_legacy_from_segment_metas) {
    RowsetMetadataPB rs;
    auto* s0 = rs.add_segment_metas();
    s0->set_filename("seg0.dat");
    s0->set_size(100);
    s0->set_encryption_meta("enc0");
    s0->set_shared(true);
    s0->set_bundle_file_offset(0); // 0 is a legitimate value
    auto* s1 = rs.add_segment_metas();
    s1->set_filename("seg1.dat");
    s1->set_size(200);
    s1->set_encryption_meta("enc1");
    s1->set_shared(false);
    s1->set_bundle_file_offset(4096);

    ASSERT_OK(normalize_rowset_before_save(&rs));

    // segment_metas stays the source of truth and is unchanged.
    ASSERT_EQ(2, rs.segment_metas_size());
    // Legacy arrays are filled to match, all-or-nothing per array.
    ASSERT_EQ(2, rs.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rs.deprecated_segments(0));
    EXPECT_EQ("seg1.dat", rs.deprecated_segments(1));
    ASSERT_EQ(2, rs.deprecated_segment_size_size());
    EXPECT_EQ(100, rs.deprecated_segment_size(0));
    EXPECT_EQ(200, rs.deprecated_segment_size(1));
    ASSERT_EQ(2, rs.deprecated_segment_encryption_metas_size());
    EXPECT_EQ("enc0", rs.deprecated_segment_encryption_metas(0));
    ASSERT_EQ(2, rs.deprecated_shared_segments_size());
    EXPECT_TRUE(rs.deprecated_shared_segments(0));
    EXPECT_FALSE(rs.deprecated_shared_segments(1));
    ASSERT_EQ(2, rs.deprecated_bundle_file_offsets_size());
    EXPECT_EQ(0, rs.deprecated_bundle_file_offsets(0));
    EXPECT_EQ(4096, rs.deprecated_bundle_file_offsets(1));
}

TEST(LakeProtoNormalizerTest, before_save_unencrypted_unbundled_omits_optional_arrays) {
    RowsetMetadataPB rs;
    auto* s0 = rs.add_segment_metas();
    s0->set_filename("seg0.dat");
    s0->set_size(100);
    // no encryption, no shared, no bundle offset

    ASSERT_OK(normalize_rowset_before_save(&rs));

    ASSERT_EQ(1, rs.deprecated_segments_size());
    ASSERT_EQ(1, rs.deprecated_segment_size_size());
    // Optional arrays stay empty when no segment carries the attribute.
    EXPECT_EQ(0, rs.deprecated_segment_encryption_metas_size());
    EXPECT_EQ(0, rs.deprecated_shared_segments_size());
    EXPECT_EQ(0, rs.deprecated_bundle_file_offsets_size());
}

// ---- after_load: legacy -> structured back-fill (old data) --------------------------------------

TEST(LakeProtoNormalizerTest, after_load_backfills_segment_metas_from_legacy_only) {
    // Simulates a rowset written by a pre-feature BE: only the legacy parallel arrays are set.
    RowsetMetadataPB rs;
    rs.add_deprecated_segments("seg0.dat");
    rs.add_deprecated_segments("seg1.dat");
    rs.add_deprecated_segment_size(100);
    rs.add_deprecated_segment_size(200);
    rs.add_deprecated_segment_encryption_metas("enc0");
    rs.add_deprecated_segment_encryption_metas("enc1");
    rs.add_deprecated_shared_segments(true);
    rs.add_deprecated_shared_segments(false);
    rs.add_deprecated_bundle_file_offsets(0);
    rs.add_deprecated_bundle_file_offsets(4096);

    normalize_rowset_after_load(&rs);

    ASSERT_EQ(2, rs.segment_metas_size());
    EXPECT_EQ("seg0.dat", rs.segment_metas(0).filename());
    EXPECT_EQ(100, rs.segment_metas(0).size());
    EXPECT_EQ("enc0", rs.segment_metas(0).encryption_meta());
    EXPECT_TRUE(rs.segment_metas(0).shared());
    EXPECT_TRUE(rs.segment_metas(0).has_bundle_file_offset());
    EXPECT_EQ(0, rs.segment_metas(0).bundle_file_offset());
    EXPECT_EQ("seg1.dat", rs.segment_metas(1).filename());
    EXPECT_EQ(4096, rs.segment_metas(1).bundle_file_offset());
    // Legacy arrays are dropped once back-filled; segment_metas is the sole in-memory source.
    EXPECT_EQ(0, rs.deprecated_segments_size());
    EXPECT_EQ(0, rs.deprecated_segment_size_size());
    EXPECT_EQ(0, rs.deprecated_segment_encryption_metas_size());
    EXPECT_EQ(0, rs.deprecated_shared_segments_size());
    EXPECT_EQ(0, rs.deprecated_bundle_file_offsets_size());
}

TEST(LakeProtoNormalizerTest, after_load_merges_file_attrs_into_existing_sortkey_only_segment_metas) {
    // A rowset from a BE that had segment_metas (sort keys/num_rows) but NOT the new file-attr
    // fields, which still live in the legacy arrays.
    RowsetMetadataPB rs;
    auto* s0 = rs.add_segment_metas();
    s0->set_num_rows(10);
    s0->set_segment_idx(7);
    auto* s1 = rs.add_segment_metas();
    s1->set_num_rows(20);
    s1->set_segment_idx(8);
    rs.add_deprecated_segments("seg0.dat");
    rs.add_deprecated_segments("seg1.dat");
    rs.add_deprecated_segment_size(100);
    rs.add_deprecated_segment_size(200);

    normalize_rowset_after_load(&rs);

    ASSERT_EQ(2, rs.segment_metas_size());
    // Pre-existing fields preserved.
    EXPECT_EQ(10, rs.segment_metas(0).num_rows());
    EXPECT_EQ(7, rs.segment_metas(0).segment_idx());
    // File attrs merged in from legacy.
    EXPECT_EQ("seg0.dat", rs.segment_metas(0).filename());
    EXPECT_EQ(100, rs.segment_metas(0).size());
    EXPECT_EQ("seg1.dat", rs.segment_metas(1).filename());
    EXPECT_EQ(20, rs.segment_metas(1).num_rows());
}

// ---- round-trip + consistency -------------------------------------------------------------------

TEST(LakeProtoNormalizerTest, round_trip_save_then_load_is_consistent) {
    RowsetMetadataPB produced;
    for (int i = 0; i < 3; ++i) {
        auto* s = produced.add_segment_metas();
        s->set_filename("seg" + std::to_string(i) + ".dat");
        s->set_size(100 * (i + 1));
        s->set_num_rows(10 * (i + 1));
        s->set_segment_idx(i);
    }
    ASSERT_OK(normalize_rowset_before_save(&produced));

    // On disk (the produced copy) both segment_metas and the legacy arrays exist, so an old BE can
    // still read it.
    ASSERT_EQ(3, produced.deprecated_segments_size());

    RowsetMetadataPB reloaded = produced;
    normalize_rowset_after_load(&reloaded);

    ASSERT_EQ(3, reloaded.segment_metas_size());
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(produced.segment_metas(i).filename(), reloaded.segment_metas(i).filename());
        EXPECT_EQ(produced.segment_metas(i).size(), reloaded.segment_metas(i).size());
        EXPECT_EQ(produced.segment_metas(i).num_rows(), reloaded.segment_metas(i).num_rows());
    }
    // In memory, after_load keeps only segment_metas.
    EXPECT_EQ(0, reloaded.deprecated_segments_size());
    EXPECT_EQ(0, reloaded.deprecated_segment_size_size());
}

// A segment removed from segment_metas (e.g. partial-compaction trim) must NOT be resurrected from the
// legacy arrays at save time. In production the metadata is after-loaded first (legacy arrays cleared),
// so the trim leaves deprecated_segments empty and before_save rebuilds it from the trimmed segment_metas.
TEST(LakeProtoNormalizerTest, before_save_does_not_resurrect_removed_segment) {
    RowsetMetadataPB rs;
    for (int i = 0; i < 3; ++i) {
        auto* s = rs.add_segment_metas();
        s->set_filename("seg" + std::to_string(i) + ".dat");
        s->set_size(100);
    }
    // Canonical in-memory state: after-load has cleared the legacy arrays. Now trim the middle segment.
    rs.mutable_segment_metas()->erase(rs.mutable_segment_metas()->begin() + 1);
    ASSERT_EQ(2, rs.segment_metas_size());
    ASSERT_EQ(0, rs.deprecated_segments_size());

    ASSERT_OK(normalize_rowset_before_save(&rs));
    // Legacy rebuilt to exactly match segment_metas; the removed segment is gone, none resurrected.
    ASSERT_EQ(2, rs.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rs.deprecated_segments(0));
    EXPECT_EQ("seg2.dat", rs.deprecated_segments(1));
}

// Fail-closed: an un-normalized legacy-shaped rowset (more legacy names than segment_metas slots, i.e.
// after-load was skipped) must be REFUSED at before-save rather than silently truncated -- the no-extend
// rebuild would otherwise drop the tail names and make the tablet unreadable.
TEST(LakeProtoNormalizerTest, before_save_rejects_unnormalized_legacy_longer_than_segment_metas) {
    RowsetMetadataPB rs;
    rs.add_segment_metas()->set_num_rows(10); // 1 segment_metas, no filename
    rs.add_deprecated_segments("s0.dat");     // 2 real legacy names -> longer than segment_metas
    rs.add_deprecated_segments("s1.dat");

    auto status = normalize_rowset_before_save(&rs);
    EXPECT_TRUE(status.is_corruption()) << status.to_string();
    // Refused before mutating anything: the real names are intact, not truncated.
    ASSERT_EQ(2, rs.deprecated_segments_size());
    EXPECT_EQ("s0.dat", rs.deprecated_segments(0));
    EXPECT_EQ("s1.dat", rs.deprecated_segments(1));
}

// Fail-closed analog for op_write dels / rewrite_segments: legacy arrays longer than the structured
// arrays are refused rather than truncated. (The `*_meta_size() > 0` qualifier still lets the legitimate
// "old producer wrote only the legacy array" case through -- see before_save_preserves_legacy_when_segment_metas_empty.)
TEST(LakeProtoNormalizerTest, before_save_rejects_unnormalized_op_write_legacy_longer_than_meta) {
    TxnLogPB::OpWrite del_op;
    del_op.add_dels_meta(); // 1 dels_meta, no name
    del_op.add_deprecated_dels("d0");
    del_op.add_deprecated_dels("d1"); // 2 legacy del names -> longer
    EXPECT_TRUE(normalize_op_write_before_save(&del_op).is_corruption());

    TxnLogPB::OpWrite rewrite_op;
    rewrite_op.add_rewrite_segments_meta(); // 1 rewrite_segments_meta, no name
    rewrite_op.add_deprecated_rewrite_segments("rw0");
    rewrite_op.add_deprecated_rewrite_segments("rw1"); // 2 legacy -> longer
    EXPECT_TRUE(normalize_op_write_before_save(&rewrite_op).is_corruption());
}

// A rowset must be either fully bundled or fully standalone. before_save rejects a mixed state,
// because the flat legacy bundle_file_offsets array cannot represent "absent" (offset 0 is valid).
TEST(LakeProtoNormalizerTest, before_save_rejects_mixed_bundle_file_offsets) {
    RowsetMetadataPB rowset;
    auto* s0 = rowset.add_segment_metas();
    s0->set_filename("seg0.dat");
    s0->set_bundle_file_offset(0);
    auto* s1 = rowset.add_segment_metas();
    s1->set_filename("seg1.dat"); // no bundle_file_offset -> mixed

    auto status = normalize_rowset_before_save(&rowset);
    EXPECT_TRUE(status.is_corruption()) << status.to_string();
}

// before_save must NOT wipe legacy arrays when segment_metas is empty (e.g. metadata built directly
// from the legacy fields, such as json_to_pb test data). There is no authoritative structured source
// to rebuild from, so the legacy arrays must be left intact.
TEST(LakeProtoNormalizerTest, before_save_preserves_legacy_when_segment_metas_empty) {
    RowsetMetadataPB rowset;
    rowset.add_deprecated_segments("seg0.dat");
    rowset.add_deprecated_segments("seg1.dat");
    rowset.add_deprecated_segment_size(100);
    rowset.add_deprecated_segment_size(200);
    rowset.add_deprecated_bundle_file_offsets(0);
    rowset.add_deprecated_bundle_file_offsets(1000);

    ASSERT_OK(normalize_rowset_before_save(&rowset));

    ASSERT_EQ(0, rowset.segment_metas_size());
    ASSERT_EQ(2, rowset.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rowset.deprecated_segments(0));
    EXPECT_EQ("seg1.dat", rowset.deprecated_segments(1));
    ASSERT_EQ(2, rowset.deprecated_segment_size_size());
    ASSERT_EQ(2, rowset.deprecated_bundle_file_offsets_size());

    TxnLogPB::OpWrite op_write;
    op_write.add_deprecated_dels("del0");
    op_write.add_deprecated_rewrite_segments("rewrite0");
    ASSERT_OK(normalize_op_write_before_save(&op_write));
    ASSERT_EQ(0, op_write.dels_meta_size());
    ASSERT_EQ(1, op_write.deprecated_dels_size());
    EXPECT_EQ("del0", op_write.deprecated_dels(0));
    ASSERT_EQ(1, op_write.deprecated_rewrite_segments_size());
    EXPECT_EQ("rewrite0", op_write.deprecated_rewrite_segments(0));
}

// ---- OpWrite dels / rewrite_segments ------------------------------------------------------------

TEST(LakeProtoNormalizerTest, opwrite_dels_and_rewrite_segments_round_trip) {
    TxnLogPB::OpWrite op;
    auto* d0 = op.add_dels_meta();
    d0->set_name("del0");
    d0->set_encryption_meta("denc0");
    d0->set_shared(true);
    auto* d1 = op.add_dels_meta();
    d1->set_name("del1");
    d1->set_encryption_meta("denc1");
    d1->set_shared(false);
    op.add_rewrite_segments_meta()->set_name("rw0");

    ASSERT_OK(normalize_op_write_before_save(&op));
    ASSERT_EQ(2, op.deprecated_dels_size());
    EXPECT_EQ("del0", op.deprecated_dels(0));
    ASSERT_EQ(2, op.deprecated_del_encryption_metas_size());
    EXPECT_EQ("denc1", op.deprecated_del_encryption_metas(1));
    ASSERT_EQ(2, op.deprecated_shared_dels_size());
    EXPECT_TRUE(op.deprecated_shared_dels(0));
    ASSERT_EQ(1, op.deprecated_rewrite_segments_size());
    EXPECT_EQ("rw0", op.deprecated_rewrite_segments(0));

    // Legacy-only old log -> back-fill structured fields.
    TxnLogPB::OpWrite old_op;
    old_op.add_deprecated_dels("del0");
    old_op.add_deprecated_dels("del1");
    old_op.add_deprecated_del_encryption_metas("denc0");
    old_op.add_deprecated_del_encryption_metas("denc1");
    old_op.add_deprecated_rewrite_segments("rw0");
    normalize_op_write_after_load(&old_op);
    ASSERT_EQ(2, old_op.dels_meta_size());
    EXPECT_EQ("del0", old_op.dels_meta(0).name());
    EXPECT_EQ("denc1", old_op.dels_meta(1).encryption_meta());
    ASSERT_EQ(1, old_op.rewrite_segments_meta_size());
    EXPECT_EQ("rw0", old_op.rewrite_segments_meta(0).name());
    // Legacy arrays dropped once back-filled.
    EXPECT_EQ(0, old_op.deprecated_dels_size());
    EXPECT_EQ(0, old_op.deprecated_del_encryption_metas_size());
    EXPECT_EQ(0, old_op.deprecated_rewrite_segments_size());
}

// ---- before_save: non-destructive on un-normalized (legacy-shaped) input ------------------------

// The bug: an old worker (pre-refactor proto) sends a rowset whose segment_metas carry sort-key fields
// but NO filename, with the real names only in deprecated_segments. A destructive before_save would
// clear deprecated_segments and rebuild it from the empty filename() -> [""]. before_save must back-fill
// filename from the legacy arrays first, so BOTH the legacy arrays and segment_metas keep the real names.
TEST(LakeProtoNormalizerTest, before_save_backfills_filename_from_legacy_when_segment_metas_lacks_file_attrs) {
    RowsetMetadataPB rs;
    auto* s0 = rs.add_segment_metas();
    s0->set_num_rows(10);
    s0->set_segment_idx(0);
    auto* s1 = rs.add_segment_metas();
    s1->set_num_rows(20);
    s1->set_segment_idx(1);
    rs.add_deprecated_segments("seg0.dat");
    rs.add_deprecated_segments("seg1.dat");
    rs.add_deprecated_segment_size(100);
    rs.add_deprecated_segment_size(200);

    ASSERT_OK(normalize_rowset_before_save(&rs));

    // Legacy arrays preserved (NOT emptied / not [""]).
    ASSERT_EQ(2, rs.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rs.deprecated_segments(0));
    EXPECT_EQ("seg1.dat", rs.deprecated_segments(1));
    // segment_metas back-filled with the real file attrs; pre-existing fields preserved.
    ASSERT_EQ(2, rs.segment_metas_size());
    EXPECT_EQ("seg0.dat", rs.segment_metas(0).filename());
    EXPECT_EQ(100, rs.segment_metas(0).size());
    EXPECT_EQ(10, rs.segment_metas(0).num_rows());
    EXPECT_EQ("seg1.dat", rs.segment_metas(1).filename());
    EXPECT_EQ(200, rs.segment_metas(1).size());
}

// after_load -> before_save -> after_load is stable; filenames survive every hop even when the first
// save sees un-normalized legacy-shaped input.
TEST(LakeProtoNormalizerTest, before_save_after_load_round_trip_is_stable_for_legacy_shaped_input) {
    RowsetMetadataPB rs;
    rs.add_segment_metas()->set_num_rows(10); // sort-key-only, no filename
    rs.add_segment_metas()->set_num_rows(20);
    rs.add_deprecated_segments("seg0.dat");
    rs.add_deprecated_segments("seg1.dat");

    ASSERT_OK(normalize_rowset_before_save(&rs));
    ASSERT_EQ(2, rs.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rs.deprecated_segments(0));

    normalize_rowset_after_load(&rs);
    EXPECT_EQ(0, rs.deprecated_segments_size()); // canonical in memory
    EXPECT_EQ("seg0.dat", rs.segment_metas(0).filename());

    ASSERT_OK(normalize_rowset_before_save(&rs));
    ASSERT_EQ(2, rs.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rs.deprecated_segments(0));
    EXPECT_EQ("seg1.dat", rs.deprecated_segments(1));
}

// When a segment's name is absent from BOTH segment_metas and deprecated_segments, before_save must not
// crash and must not fabricate a name (it can only emit the empty value; the loud log is the signal).
TEST(LakeProtoNormalizerTest, before_save_empty_filename_in_both_does_not_fabricate) {
    RowsetMetadataPB rs;
    rs.add_segment_metas()->set_num_rows(10); // no filename, and no deprecated_segments either

    ASSERT_OK(normalize_rowset_before_save(&rs));

    ASSERT_EQ(1, rs.segment_metas_size());
    EXPECT_TRUE(rs.segment_metas(0).filename().empty());
    ASSERT_EQ(1, rs.deprecated_segments_size());
    EXPECT_EQ("", rs.deprecated_segments(0)); // emitted, not fabricated
}

// op_write dels / rewrite_segments: before_save back-fills names from the legacy arrays for
// un-normalized input (mirrors the rowset path), preserving the legacy arrays.
TEST(LakeProtoNormalizerTest, before_save_backfills_op_write_dels_and_rewrite_from_legacy) {
    TxnLogPB::OpWrite op;
    // dels_meta / rewrite_segments_meta entries exist but lack names; real names in the legacy arrays.
    op.add_dels_meta();
    op.add_dels_meta();
    op.add_deprecated_dels("del0");
    op.add_deprecated_dels("del1");
    op.add_rewrite_segments_meta();
    op.add_deprecated_rewrite_segments("rw0");

    ASSERT_OK(normalize_op_write_before_save(&op));

    ASSERT_EQ(2, op.deprecated_dels_size());
    EXPECT_EQ("del0", op.deprecated_dels(0));
    EXPECT_EQ("del1", op.deprecated_dels(1));
    EXPECT_EQ("del0", op.dels_meta(0).name());
    EXPECT_EQ("del1", op.dels_meta(1).name());
    ASSERT_EQ(1, op.deprecated_rewrite_segments_size());
    EXPECT_EQ("rw0", op.deprecated_rewrite_segments(0));
    EXPECT_EQ("rw0", op.rewrite_segments_meta(0).name());
}

// A present-but-EMPTY name (set_filename("") -> has_filename()==true) must still be recovered from the
// legacy array, not persisted as "". The name back-fill guards key on has_X() || X().empty() exactly so
// an empty name is treated as "needs filling"; an empty name resolves to ".../data/" and is never valid.
TEST(LakeProtoNormalizerTest, before_save_recovers_present_but_empty_filename_from_legacy) {
    RowsetMetadataPB rs;
    auto* s0 = rs.add_segment_metas();
    s0->set_num_rows(10);
    s0->set_filename(""); // present-but-empty: has_filename() is true, so a has_filename()-only guard would skip it
    rs.add_deprecated_segments("seg0.dat"); // real name survives only in the legacy array

    ASSERT_OK(normalize_rowset_before_save(&rs));

    EXPECT_EQ("seg0.dat", rs.segment_metas(0).filename()); // recovered, not left ""
    ASSERT_EQ(1, rs.deprecated_segments_size());
    EXPECT_EQ("seg0.dat", rs.deprecated_segments(0)); // rebuilt from the recovered name, not [""]
}

// op_write analog: present-but-empty del / rewrite names are recovered from the legacy arrays too.
TEST(LakeProtoNormalizerTest, before_save_recovers_present_but_empty_op_write_names_from_legacy) {
    TxnLogPB::OpWrite op;
    op.add_dels_meta()->set_name(""); // present-but-empty
    op.add_deprecated_dels("del0");
    op.add_rewrite_segments_meta()->set_name(""); // present-but-empty
    op.add_deprecated_rewrite_segments("rw0");

    ASSERT_OK(normalize_op_write_before_save(&op));

    EXPECT_EQ("del0", op.dels_meta(0).name());
    EXPECT_EQ("del0", op.deprecated_dels(0));
    EXPECT_EQ("rw0", op.rewrite_segments_meta(0).name());
    EXPECT_EQ("rw0", op.deprecated_rewrite_segments(0));
}

<<<<<<< HEAD
=======
// ---- after_load: a rowset of a newer BE that a pre-feature BE changed (rolling upgrade) -----------
// The newer BE writes the structured fields and the legacy arrays. The pre-feature BE that publishes the
// rowset carries segment_metas along and changes the legacy arrays only.

// The publish of a row-mode partial update rewrites the loaded segment to a complete one in a new file.
TEST(LakeProtoNormalizerTest, after_load_takes_segment_replaced_by_pre_feature_be) {
    RowsetMetadataPB rs;
    auto* partial = rs.add_segment_metas();
    partial->set_filename("partial.dat");
    partial->set_size(100);
    partial->set_encryption_meta("enc_partial");
    partial->set_shared(true);
    partial->set_bundle_file_offset(4096);
    partial->add_vector_index_ids(7);
    partial->set_segment_vector_index_uid(11);
    partial->set_num_rows(10);
    partial->set_segment_idx(3);
    partial->set_sort_key_min_encoded("a");
    partial->set_sort_key_max_encoded("z");
    ASSERT_OK(normalize_rowset_before_save(&rs));
    rs.set_deprecated_segments(0, "full.dat");
    rs.set_deprecated_segment_size(0, 300);
    rs.set_deprecated_segment_encryption_metas(0, "enc_full");
    rs.set_deprecated_shared_segments(0, false);
    rs.clear_deprecated_bundle_file_offsets();

    normalize_rowset_after_load(&rs);

    ASSERT_EQ(1, rs.segment_metas_size());
    const auto& full = rs.segment_metas(0);
    EXPECT_EQ("full.dat", full.filename());
    EXPECT_EQ(300, full.size());
    EXPECT_EQ("enc_full", full.encryption_meta());
    EXPECT_FALSE(full.shared());
    EXPECT_FALSE(full.has_bundle_file_offset());
    // The names of the .vi files derive from the name of the replaced file.
    EXPECT_EQ(0, full.vector_index_ids_size());
    EXPECT_FALSE(full.has_segment_vector_index_uid());
    // The rewrite keeps the rows and their order.
    EXPECT_EQ(10, full.num_rows());
    EXPECT_EQ(3, full.segment_idx());
    EXPECT_EQ("a", full.sort_key_min_encoded());
    EXPECT_EQ("z", full.sort_key_max_encoded());
}

// The pre-feature BE drops the offsets of all segments when it replaces one, but the other one is still in
// its bundle file.
TEST(LakeProtoNormalizerTest, after_load_keeps_bundle_offset_of_segment_next_to_replaced_one) {
    RowsetMetadataPB rs;
    auto* partial = rs.add_segment_metas();
    partial->set_filename("partial.dat");
    partial->set_size(100);
    partial->set_bundle_file_offset(4096);
    auto* untouched = rs.add_segment_metas();
    untouched->set_filename("untouched.dat");
    untouched->set_size(200);
    untouched->set_bundle_file_offset(8192);
    ASSERT_OK(normalize_rowset_before_save(&rs));
    rs.set_deprecated_segments(0, "full.dat");
    rs.set_deprecated_segment_size(0, 300);
    rs.clear_deprecated_bundle_file_offsets();

    normalize_rowset_after_load(&rs);

    ASSERT_EQ(2, rs.segment_metas_size());
    EXPECT_EQ("full.dat", rs.segment_metas(0).filename());
    EXPECT_EQ(300, rs.segment_metas(0).size());
    EXPECT_FALSE(is_physical_bundle_segment(rs.segment_metas(0)));
    EXPECT_EQ("untouched.dat", rs.segment_metas(1).filename());
    EXPECT_EQ(8192, rs.segment_metas(1).bundle_file_offset());
    EXPECT_TRUE(is_physical_bundle_segment(rs.segment_metas(1)));
    // The next publish can save the rowset, and every BE version reads both segments in the right place.
    ASSERT_OK(normalize_rowset_before_save(&rs));
    ASSERT_EQ(2, rs.deprecated_bundle_file_offsets_size());
    EXPECT_EQ(0, rs.deprecated_bundle_file_offsets(0));
    EXPECT_EQ(8192, rs.deprecated_bundle_file_offsets(1));
}

// A replication from a newer cluster copies the files and gives them new names. A standalone file with a synthetic
// offset must not become a bundle file: the next replication of the same file would fail.
TEST(LakeProtoNormalizerTest, after_load_keeps_bundle_offsets_of_files_copied_by_pre_feature_be) {
    RowsetMetadataPB rs;
    auto* bundled = rs.add_segment_metas();
    bundled->set_filename("bundled.dat");
    bundled->set_size(100);
    bundled->set_bundle_file_offset(0);
    auto* standalone = rs.add_segment_metas();
    standalone->set_filename("standalone.dat");
    standalone->set_size(200);
    give_standalone_segments_a_bundle_offset(&rs);
    ASSERT_OK(normalize_rowset_before_save(&rs));
    rs.set_deprecated_segments(0, "bundled_copy.dat");
    rs.set_deprecated_segments(1, "standalone_copy.dat");

    normalize_rowset_after_load(&rs);

    ASSERT_EQ(2, rs.segment_metas_size());
    EXPECT_EQ("bundled_copy.dat", rs.segment_metas(0).filename());
    EXPECT_EQ("standalone_copy.dat", rs.segment_metas(1).filename());
    EXPECT_TRUE(rs.segment_metas(0).has_bundle_file_offset());
    EXPECT_TRUE(rs.segment_metas(1).has_bundle_file_offset());
    EXPECT_TRUE(is_physical_bundle_segment(rs.segment_metas(0)));
    EXPECT_FALSE(is_physical_bundle_segment(rs.segment_metas(1)));
}

// The publish of a multi-statement transaction appends the segments of the later statements.
TEST(LakeProtoNormalizerTest, after_load_takes_segments_appended_by_pre_feature_be) {
    RowsetMetadataPB rs;
    auto* partial = rs.add_segment_metas();
    partial->set_filename("partial.dat");
    partial->set_size(100);
    ASSERT_OK(normalize_rowset_before_save(&rs));
    rs.set_deprecated_segments(0, "full.dat");
    rs.set_deprecated_segment_size(0, 300);
    rs.add_deprecated_segments("next.dat");
    rs.add_deprecated_segment_size(200);

    normalize_rowset_after_load(&rs);

    ASSERT_EQ(2, rs.segment_metas_size());
    EXPECT_EQ("full.dat", rs.segment_metas(0).filename());
    EXPECT_EQ(300, rs.segment_metas(0).size());
    EXPECT_EQ("next.dat", rs.segment_metas(1).filename());
    EXPECT_EQ(200, rs.segment_metas(1).size());
}

// The first segment was in a bundle file. The appended one is a file of its own or in another bundle file, whose
// offset a 4.0 BE drops. Nobody can tell, so it gets no offset, and the rowset is not saved again.
TEST(LakeProtoNormalizerTest, after_load_does_not_guess_bundle_offset_of_appended_segment) {
    RowsetMetadataPB appended;
    auto* first = appended.add_segment_metas();
    first->set_filename("bundled.dat");
    first->set_size(100);
    first->set_bundle_file_offset(4096);
    ASSERT_OK(normalize_rowset_before_save(&appended));
    appended.add_deprecated_segments("next.dat");
    appended.add_deprecated_segment_size(200);
    auto replaced_and_appended = appended;
    replaced_and_appended.set_deprecated_segments(0, "full.dat");
    replaced_and_appended.set_deprecated_segment_size(0, 300);
    replaced_and_appended.clear_deprecated_bundle_file_offsets();

    for (auto* rs : {&appended, &replaced_and_appended}) {
        normalize_rowset_after_load(rs);

        ASSERT_EQ(2, rs->segment_metas_size());
        EXPECT_EQ(rs == &appended ? "bundled.dat" : "full.dat", rs->segment_metas(0).filename());
        EXPECT_EQ(rs == &appended ? 4096 : 0, rs->segment_metas(0).bundle_file_offset());
        EXPECT_EQ("next.dat", rs->segment_metas(1).filename());
        EXPECT_FALSE(rs->segment_metas(1).has_bundle_file_offset());
        EXPECT_TRUE(normalize_rowset_before_save(rs).is_corruption());
    }
}

// A tablet split marks the files as shared. A file that either side calls shared is never taken for a
// private one, because vacuum would delete it while the other tablet still reads it.
TEST(LakeProtoNormalizerTest, after_load_takes_shared_flag_set_by_pre_feature_be) {
    RowsetMetadataPB rs;
    auto* s0 = rs.add_segment_metas();
    s0->set_filename("seg0.dat");
    s0->set_shared(false);
    auto* s1 = rs.add_segment_metas();
    s1->set_filename("seg1.dat");
    s1->set_shared(true);
    ASSERT_OK(normalize_rowset_before_save(&rs));
    rs.set_deprecated_shared_segments(0, true);
    rs.set_deprecated_shared_segments(1, false);

    normalize_rowset_after_load(&rs);

    EXPECT_TRUE(rs.segment_metas(0).shared());
    EXPECT_TRUE(rs.segment_metas(1).shared());
}

// The legacy arrays are no source where they have no name for a segment (a BE that saved segment_metas
// without the legacy arrays), or cannot be matched by position.
TEST(LakeProtoNormalizerTest, after_load_keeps_segment_metas_without_matching_legacy_names) {
    RowsetMetadataPB expected;
    for (int i = 0; i < 2; ++i) {
        auto* segment = expected.add_segment_metas();
        segment->set_filename(i == 0 ? "seg0.dat" : "seg1.dat");
        segment->set_size(100);
    }
    auto no_names = expected;
    auto empty_names = expected;
    empty_names.add_deprecated_segments("");
    empty_names.add_deprecated_segments("");
    auto fewer_names = expected;
    fewer_names.add_deprecated_segments("seg1.dat");

    for (auto* rs : {&no_names, &empty_names, &fewer_names}) {
        normalize_rowset_after_load(rs);
        EXPECT_EQ(expected.ShortDebugString(), rs->ShortDebugString());
    }
}

// The output rowset of a partial compaction keeps some segments of the last input rowset. The pre-feature BE
// drops them from that input rowset, so that vacuum leaves them alone.
TEST(LakeProtoNormalizerTest, after_load_drops_compaction_input_segments_dropped_by_pre_feature_be) {
    TabletMetadataPB metadata;
    auto* input = metadata.add_compaction_inputs();
    for (int i = 0; i < 4; ++i) {
        auto* segment = input->add_segment_metas();
        segment->set_filename("seg" + std::to_string(i) + ".dat");
        segment->set_size(100 + i);
    }
    ASSERT_OK(normalize_tablet_metadata_before_save(&metadata));
    // Only seg1.dat and seg2.dat were compacted.
    input->mutable_deprecated_segments()->RemoveLast();
    input->mutable_deprecated_segments()->DeleteSubrange(0, 1);

    normalize_tablet_metadata_after_load(&metadata);

    ASSERT_EQ(2, input->segment_metas_size());
    EXPECT_EQ("seg1.dat", input->segment_metas(0).filename());
    EXPECT_EQ(101, input->segment_metas(0).size());
    EXPECT_EQ("seg2.dat", input->segment_metas(1).filename());
    EXPECT_EQ(102, input->segment_metas(1).size());
}

// ---- after_load: force cloud-native persistent index for primary-key tablets --------------------

TEST(LakeProtoNormalizerTest, after_load_upgrades_pk_in_memory_index_to_cloud_native) {
    TabletMetadataPB metadata;
    metadata.mutable_schema()->set_keys_type(KeysType::PRIMARY_KEYS);
    // In-memory index (enable_persistent_index unset/false).
    metadata.set_enable_persistent_index(false);

    normalize_tablet_metadata_after_load(&metadata);

    EXPECT_TRUE(metadata.enable_persistent_index());
    EXPECT_EQ(PersistentIndexTypePB::CLOUD_NATIVE, metadata.persistent_index_type());
}

TEST(LakeProtoNormalizerTest, after_load_upgrades_pk_local_index_to_cloud_native) {
    TabletMetadataPB metadata;
    metadata.mutable_schema()->set_keys_type(KeysType::PRIMARY_KEYS);
    metadata.set_enable_persistent_index(true);
    metadata.set_persistent_index_type(PersistentIndexTypePB::LOCAL);

    normalize_tablet_metadata_after_load(&metadata);

    EXPECT_TRUE(metadata.enable_persistent_index());
    EXPECT_EQ(PersistentIndexTypePB::CLOUD_NATIVE, metadata.persistent_index_type());
}

TEST(LakeProtoNormalizerTest, after_load_leaves_non_pk_tablet_untouched) {
    TabletMetadataPB metadata;
    metadata.mutable_schema()->set_keys_type(KeysType::DUP_KEYS);
    metadata.set_enable_persistent_index(false);
    metadata.set_persistent_index_type(PersistentIndexTypePB::LOCAL);

    normalize_tablet_metadata_after_load(&metadata);

    EXPECT_FALSE(metadata.enable_persistent_index());
    EXPECT_EQ(PersistentIndexTypePB::LOCAL, metadata.persistent_index_type());
}

>>>>>>> e8a878e ([BugFix] Fix wrong values of partial updates while the CNs are upgraded one by one (#88636))
} // namespace starrocks::lake
