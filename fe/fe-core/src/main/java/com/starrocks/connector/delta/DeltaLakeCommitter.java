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

import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.thrift.TDeltaLakeDataFile;
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ExpressionHandler;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.MetricsReporter;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.hook.PostCommitHook;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Appends data files a Delta Lake INSERT wrote to the Delta log, through a Delta Kernel {@link Transaction}.
 *
 * <p>Kernel retries a commit that lost the race for a log version, after rebasing onto the winning commits. It also
 * retries an I/O failure at the same version, but forgets that an earlier attempt failed that way, and its retry
 * limit can fire after such an attempt. A failed attempt that never reached the store would let the files be deleted;
 * one that did may have created the log file. So the engine's JSON handler is wrapped to record any attempt to write
 * the log entry that succeeded or ended in something other than "already exists", and the files are kept after one:
 * a failure inside Kernel after a log entry was written must not delete files that the entry references.
 *
 * <p>Of the post-commit hooks only the checkpoint is run, best effort, so that readers of a table only StarRocks
 * writes do not replay an ever longer log; Kernel decides when one is due (delta.checkpointInterval).
 */
public final class DeltaLakeCommitter {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeCommitter.class);

    /** What a successful commit did. */
    public static final class Result {
        private final long readVersion;
        private final long committedVersion;
        private final long attempts;
        private final long files;
        private final long rows;
        private final long bytes;

        Result(long readVersion, long committedVersion, long attempts, long files, long rows, long bytes) {
            this.readVersion = readVersion;
            this.committedVersion = committedVersion;
            this.attempts = attempts;
            this.files = files;
            this.rows = rows;
            this.bytes = bytes;
        }

        public long getReadVersion() {
            return readVersion;
        }

        public long getCommittedVersion() {
            return committedVersion;
        }

        public long getAttempts() {
            return attempts;
        }

        public long getFiles() {
            return files;
        }

        public long getRows() {
            return rows;
        }

        public long getBytes() {
            return bytes;
        }
    }

    private DeltaLakeCommitter() {
    }

    /**
     * Commits {@code files} as one append on top of {@code snapshot}.
     *
     * @param engine     an engine whose JSON handler writes the log entry with the S3 log store
     * @param maxRetries Kernel's retry limit for a commit that lost the race for a version
     * @throws DeltaLakeCommitException {@link DeltaLakeCommitException#isOutcomeUnknown()} tells whether the files can
     *                                  be deleted
     */
    public static Result commit(Engine engine, Snapshot snapshot, List<TDeltaLakeDataFile> files, int maxRetries,
                                long modificationTime, Runnable beforeCommit) {
        TrackingEngine tracked = new TrackingEngine(engine);
        List<Row> actions;
        Transaction transaction;
        try {
            StructType schema = snapshot.getSchema();
            List<DeltaLakeCommitFiles.FileGroup> groups = DeltaLakeCommitFiles.group(files, schema,
                    snapshot.getPartitionColumnNames(), modificationTime);
            transaction = snapshot.buildUpdateTableTransaction(DeltaLakeWriteValidator.ENGINE_INFO, Operation.WRITE)
                    .withMaxRetries(maxRetries)
                    .build(tracked);
            Row transactionState = transaction.getTransactionState(tracked);
            actions = new ArrayList<>();
            for (DeltaLakeCommitFiles.FileGroup group : groups) {
                DataWriteContext context = Transaction.getWriteContext(tracked, transactionState,
                        group.getPartitionValues());
                try (CloseableIterator<Row> rows = Transaction.generateAppendActions(tracked, transactionState,
                        iteratorOf(group.getFiles().iterator()), context)) {
                    while (rows.hasNext()) {
                        actions.add(rows.next());
                    }
                }
            }
        } catch (Exception e) {
            // Nothing was written to the log: the files can be deleted.
            throw DeltaLakeCommitException.failed("Cannot prepare the Delta Lake commit: " + e.getMessage(), e,
                    ConnectorMetricsMgr.classifyFailReason(e));
        }

        beforeCommit.run();
        TransactionCommitResult result;
        try {
            result = transaction.commit(tracked, CloseableIterable.inMemoryIterable(iteratorOf(actions.iterator())));
        } catch (Exception e) {
            throw classify(e, tracked.isAmbiguous());
        }
        for (PostCommitHook hook : result.getPostCommitHooks()) {
            if (hook.getType() == PostCommitHook.PostCommitHookType.CHECKPOINT) {
                try {
                    hook.threadSafeInvoke(engine);
                } catch (Exception e) {
                    LOG.warn("Failed to write the Delta Lake checkpoint of version {}", result.getVersion(), e);
                }
            }
        }
        long rows = 0;
        long bytes = 0;
        for (TDeltaLakeDataFile file : files) {
            rows += file.getRecord_count();
            bytes += file.getFile_size_in_bytes();
        }
        long attempts = result.getTransactionReport().getTransactionMetrics().getNumCommitAttempts();
        return new Result(transaction.getReadTableVersion(), result.getVersion(), attempts, files.size(), rows, bytes);
    }

    /**
     * What a failure of {@code Transaction.commit} means for the data files. After an attempt that wrote or may have
     * written a log entry, any failure leaves the outcome unknown; Kernel's own unknown-state exception always does.
     * Otherwise the log has no entry for the files, whether a conflict, the retry limit or another error ended the
     * commit.
     */
    static DeltaLakeCommitException classify(Exception failure, boolean ambiguousAttempt) {
        if (ambiguousAttempt || failure instanceof CommitStateUnknownException) {
            return DeltaLakeCommitException.outcomeUnknown(failure);
        }
        String reason = failure instanceof ConcurrentWriteException
                || failure instanceof MaxCommitRetryLimitReachedException
                ? ConnectorMetricsMgr.REASON_CONFLICT : ConnectorMetricsMgr.classifyFailReason(failure);
        return DeltaLakeCommitException.failed("Delta Lake commit failed, the data files will be deleted and the "
                + "statement can be rerun: " + failure.getMessage(), failure, reason);
    }

    static <T> CloseableIterator<T> iteratorOf(Iterator<T> iterator) {
        return new CloseableIterator<T>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public T next() {
                return iterator.next();
            }

            @Override
            public void close() {
            }
        };
    }

    /** An engine that records whether an attempt to write a log entry may have reached the log. */
    static final class TrackingEngine implements Engine {
        private final Engine delegate;
        private final AtomicBoolean ambiguous = new AtomicBoolean();

        TrackingEngine(Engine delegate) {
            this.delegate = delegate;
        }

        boolean isAmbiguous() {
            return ambiguous.get();
        }

        @Override
        public ExpressionHandler getExpressionHandler() {
            return delegate.getExpressionHandler();
        }

        @Override
        public JsonHandler getJsonHandler() {
            return new TrackingJsonHandler(delegate.getJsonHandler(), ambiguous);
        }

        @Override
        public FileSystemClient getFileSystemClient() {
            return delegate.getFileSystemClient();
        }

        @Override
        public ParquetHandler getParquetHandler() {
            return delegate.getParquetHandler();
        }

        @Override
        public List<MetricsReporter> getMetricsReporters() {
            return delegate.getMetricsReporters();
        }
    }

    // A write that succeeded reached the store, and anything but "the file already exists" may have followed a PUT
    // that did.
    static final class TrackingJsonHandler implements JsonHandler {
        private final JsonHandler delegate;
        private final AtomicBoolean ambiguous;

        TrackingJsonHandler(JsonHandler delegate, AtomicBoolean ambiguous) {
            this.delegate = delegate;
            this.ambiguous = ambiguous;
        }

        @Override
        public ColumnarBatch parseJson(ColumnVector jsonStringVector, StructType outputSchema,
                                       Optional<ColumnVector> selectionVector) {
            return delegate.parseJson(jsonStringVector, outputSchema, selectionVector);
        }

        @Override
        public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> fileIter,
                                                              StructType physicalSchema,
                                                              Optional<Predicate> predicate) throws IOException {
            return delegate.readJsonFiles(fileIter, physicalSchema, predicate);
        }

        @Override
        public void writeJsonFileAtomically(String filePath, CloseableIterator<Row> data, boolean overwrite)
                throws IOException {
            try {
                delegate.writeJsonFileAtomically(filePath, data, overwrite);
                ambiguous.set(true);
            } catch (IOException | RuntimeException e) {
                if (!isAlreadyExists(e)) {
                    ambiguous.set(true);
                }
                throw e;
            }
        }

        private static boolean isAlreadyExists(Throwable e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
                if (cause instanceof FileAlreadyExistsException) {
                    return true;
                }
            }
            return false;
        }
    }
}
