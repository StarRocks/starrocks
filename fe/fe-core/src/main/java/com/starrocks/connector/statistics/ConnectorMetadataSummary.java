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
package com.starrocks.connector.statistics;

/**
 * A summary a connector builds in the background from one version of a table's metadata (for example one row per
 * partition of an Iceberg snapshot), kept by {@link ConnectorMetadataSummaryStore} and read by the planner.
 */
public interface ConnectorMetadataSummary {
    /** The table version the summary describes (an Iceberg snapshot id, a Paimon snapshot id, a Delta version). */
    long version();

    /** The partitions it holds. */
    long partitionCount();

    /** Its estimated heap size, taken once when built: what the store limits and evicts by. */
    long estimatedBytes();

    /** Its partitions for {@link IdentityPartitionCount} to count over; null when it cannot be counted that way. */
    default IdentityPartitionSummary identityPartitions() {
        return null;
    }

    /**
     * The table holds more partitions than a summary may, or a build would read more files than allowed: the build
     * stops. The store does not try the table again for an hour, unless the limit it ran past is raised.
     */
    final class TooLargeException extends RuntimeException {
        // the connector_metadata_summary_max_data_files_per_build the build was refused under; -1 when it ran past a
        // partition or heap limit instead
        private final long fileLimit;

        public TooLargeException(String message) {
            this(message, -1);
        }

        public TooLargeException(String message, long fileLimit) {
            super(message);
            this.fileLimit = fileLimit;
        }

        public boolean overFileLimit() {
            return fileLimit >= 0;
        }

        public long fileLimit() {
            return fileLimit;
        }
    }
}
