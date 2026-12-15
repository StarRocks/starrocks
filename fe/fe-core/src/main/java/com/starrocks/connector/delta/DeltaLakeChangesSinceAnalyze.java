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

package com.starrocks.connector.delta;

import com.starrocks.connector.statistics.TableChangesSince;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * The rows a Delta Lake table version holds beyond the table ANALYZE saw, from the commit files after its last
 * checkpoint: the files the snapshot itself was built from, read through the engine's JSON handler (and its commit
 * cache when enabled). Commits before that checkpoint are not read, so an ANALYZE older than it cannot be told.
 *
 * <p>A commit adding files with data changes and removing none appends the rows its files record; a commit changing
 * no data (OPTIMIZE and other rewrites) keeps them; a commit removing data, or changing the table metadata, cannot be
 * told.
 */
final class DeltaLakeChangesSinceAnalyze {
    // timestamp is read only to keep the ordinals; the commit's time comes from inCommitTimestamp or the file
    private static final StructType COMMIT_INFO = new StructType()
            .add("timestamp", LongType.LONG)
            .add("inCommitTimestamp", LongType.LONG)
            .add("operationMetrics", new MapType(StringType.STRING, StringType.STRING, true));
    private static final StructType ADD = new StructType()
            .add("dataChange", BooleanType.BOOLEAN)
            .add("stats", StringType.STRING);
    private static final StructType REMOVE = new StructType()
            .add("dataChange", BooleanType.BOOLEAN);
    private static final StructType METADATA = new StructType()
            .add("id", StringType.STRING);
    static final StructType READ_SCHEMA = new StructType()
            .add("commitInfo", COMMIT_INFO)
            .add("add", ADD)
            .add("remove", REMOVE)
            .add("metaData", METADATA);

    private static final int COMMIT_INFO_ORDINAL = 0;
    private static final int ADD_ORDINAL = 1;
    private static final int REMOVE_ORDINAL = 2;
    private static final int METADATA_ORDINAL = 3;

    private DeltaLakeChangesSinceAnalyze() {
    }

    // What one commit file says about the rows.
    private static final class Commit {
        // the in-commit timestamp, when the table writes one
        Long inCommitTimestamp;
        boolean metadataChanged;
        boolean dataRemoved;
        boolean dataAdded;
        long addedRows;
        // an added file without a record count
        boolean addedRowsUnknown;
        Long outputRows;
    }

    // Commits read on the planning thread at most: a longer history since ANALYZE is not told.
    static final int MAX_COMMITS = 100;

    /**
     * @param deltas the commit files after the snapshot's last checkpoint, ordered by version
     */
    static TableChangesSince since(Engine engine, List<FileStatus> deltas, long analyzedAtMillis) throws IOException {
        // Without in-commit timestamps a commit's time is its file's modification time, kept increasing with the
        // version as Delta Lake readers do; the writer's commitInfo.timestamp can run behind when the commit landed.
        long[] fileTimes = new long[deltas.size()];
        for (int i = 0; i < deltas.size(); i++) {
            long time = deltas.get(i).getModificationTime();
            fileTimes[i] = i == 0 ? time : Math.max(time, fileTimes[i - 1] + 1);
        }
        long appended = 0;
        for (int i = deltas.size() - 1; i >= 0; i--) {
            if (deltas.size() - i > MAX_COMMITS) {
                return TableChangesSince.UNKNOWN;
            }
            FileStatus file = deltas.get(i);
            Commit commit = read(engine, file);
            long committedAt = commit.inCommitTimestamp != null ? commit.inCommitTimestamp : fileTimes[i];
            if (committedAt <= analyzedAtMillis) {
                return TableChangesSince.appended(appended);
            }
            if (commit.metadataChanged || commit.dataRemoved) {
                return TableChangesSince.UNKNOWN;
            }
            if (commit.dataAdded) {
                if (!commit.addedRowsUnknown) {
                    appended += commit.addedRows;
                } else if (commit.outputRows != null) {
                    appended += commit.outputRows;
                } else {
                    return TableChangesSince.UNKNOWN;
                }
            }
        }
        // the commits after the checkpoint all came after ANALYZE: what was written before them is not known
        return TableChangesSince.UNKNOWN;
    }

    private static Commit read(Engine engine, FileStatus file) throws IOException {
        Commit commit = new Commit();
        CloseableIterator<ColumnarBatch> batches = engine.getJsonHandler()
                .readJsonFiles(singleFile(file), READ_SCHEMA, Optional.empty());
        if (engine instanceof DeltaLakeEngine deltaLakeEngine) {
            batches = deltaLakeEngine.withFileSystemAccess(batches);
        }
        try (CloseableIterator<ColumnarBatch> iterator = batches) {
            while (iterator.hasNext()) {
                try (CloseableIterator<Row> rows = iterator.next().getRows()) {
                    while (rows.hasNext()) {
                        accumulate(commit, rows.next());
                    }
                }
            }
        }
        return commit;
    }

    private static void accumulate(Commit commit, Row row) throws IOException {
        if (!row.isNullAt(METADATA_ORDINAL)) {
            commit.metadataChanged = true;
        }
        if (!row.isNullAt(REMOVE_ORDINAL)) {
            Row remove = row.getStruct(REMOVE_ORDINAL);
            // dataChange is required; a commit leaving it out is taken to change data
            if (remove.isNullAt(0) || remove.getBoolean(0)) {
                commit.dataRemoved = true;
            }
        }
        if (!row.isNullAt(ADD_ORDINAL)) {
            Row add = row.getStruct(ADD_ORDINAL);
            if (add.isNullAt(0) || add.getBoolean(0)) {
                commit.dataAdded = true;
                // only the top-level numRecords, not the per-column statistics
                Long records = add.isNullAt(1) ? null : ScanFileUtils.readNumRecords(add.getString(1));
                if (records == null) {
                    commit.addedRowsUnknown = true;
                } else {
                    commit.addedRows += records;
                }
            }
        }
        if (!row.isNullAt(COMMIT_INFO_ORDINAL)) {
            Row info = row.getStruct(COMMIT_INFO_ORDINAL);
            if (!info.isNullAt(1)) {
                commit.inCommitTimestamp = info.getLong(1);
            }
            if (!info.isNullAt(2)) {
                commit.outputRows = numOutputRows(info.getMap(2));
            }
        }
    }

    private static Long numOutputRows(MapValue metrics) {
        ColumnVector keys = metrics.getKeys();
        ColumnVector values = metrics.getValues();
        for (int i = 0; i < metrics.getSize(); i++) {
            if (!keys.isNullAt(i) && "numOutputRows".equals(keys.getString(i)) && !values.isNullAt(i)) {
                try {
                    return Long.parseLong(values.getString(i));
                } catch (NumberFormatException e) {
                    return null;
                }
            }
        }
        return null;
    }

    private static CloseableIterator<FileStatus> singleFile(FileStatus file) {
        return new CloseableIterator<>() {
            private boolean read;

            @Override
            public boolean hasNext() {
                return !read;
            }

            @Override
            public FileStatus next() {
                if (read) {
                    throw new java.util.NoSuchElementException();
                }
                read = true;
                return file;
            }

            @Override
            public void close() {
            }
        };
    }
}
