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

package com.starrocks.connector.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.expressions.Expression;

import java.util.List;

/**
 * A task of a weighted statistics sample (see IcebergMetadata#pickWeightedSampleTasks): its inverse inclusion
 * probability relative to that of the hashed tasks, so 1 for a hashed task and at most 1 for one read for certain.
 * The scan range source hands the weight to the scan as the {@link com.starrocks.catalog.IcebergTable#SAMPLE_WEIGHT}
 * column.
 */
public class IcebergSampledScanTask implements FileScanTask {
    private final FileScanTask delegate;
    private final double weight;

    public IcebergSampledScanTask(FileScanTask delegate, double weight) {
        this.delegate = delegate;
        this.weight = weight;
    }

    public FileScanTask getDelegate() {
        return delegate;
    }

    public double getWeight() {
        return weight;
    }

    // The weight of a task, 1 for a task outside a weighted sample.
    public static double weightOf(FileScanTask task) {
        return task instanceof IcebergSampledScanTask sampled ? sampled.weight : 1.0;
    }

    @Override
    public DataFile file() {
        return delegate.file();
    }

    @Override
    public List<DeleteFile> deletes() {
        return delegate.deletes();
    }

    @Override
    public PartitionSpec spec() {
        return delegate.spec();
    }

    @Override
    public long start() {
        return delegate.start();
    }

    @Override
    public long length() {
        return delegate.length();
    }

    @Override
    public Expression residual() {
        return delegate.residual();
    }

    @Override
    public Iterable<FileScanTask> split(long splitSize) {
        throw new UnsupportedOperationException("Cannot split a sampled task");
    }
}
