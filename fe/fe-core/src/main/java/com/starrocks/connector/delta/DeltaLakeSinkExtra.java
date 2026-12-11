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

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * What the commit and the cleanup of one Delta Lake INSERT need from its planning: the snapshot the statement was
 * planned on (the commit is made on it, and Kernel rebases it onto later commits), the engine to write with, and
 * whether the data files may be deleted.
 *
 * <p>The files can be deleted until {@link #markCommitStarted()}. After it they are kept, unless the commit failed in
 * a way that proves the log has no entry for them ({@link #markCommitFailedCleanly()}).
 */
public class DeltaLakeSinkExtra {
    private final String catalogName;
    private final String dbName;
    private final String tableName;
    private final String location;
    private final Snapshot snapshot;
    private final Engine engine;
    private final AtomicBoolean commitStarted = new AtomicBoolean();

    public DeltaLakeSinkExtra(String catalogName, String dbName, String tableName, String location,
                              Snapshot snapshot, Engine engine) {
        this.catalogName = catalogName;
        this.dbName = dbName;
        this.tableName = tableName;
        this.location = location;
        this.snapshot = snapshot;
        this.engine = engine;
    }

    public String getCatalogName() {
        return catalogName;
    }

    public String getDbName() {
        return dbName;
    }

    public String getTableName() {
        return tableName;
    }

    public String getLocation() {
        return location;
    }

    public Snapshot getSnapshot() {
        return snapshot;
    }

    public Engine getEngine() {
        return engine;
    }

    /** The log entry may be written from here on: the data files must not be deleted. */
    public void markCommitStarted() {
        commitStarted.set(true);
    }

    /** The commit failed and the log has no entry for the files: they can be deleted again. */
    public void markCommitFailedCleanly() {
        commitStarted.set(false);
    }

    public boolean canDeleteFiles() {
        return !commitStarted.get();
    }
}
