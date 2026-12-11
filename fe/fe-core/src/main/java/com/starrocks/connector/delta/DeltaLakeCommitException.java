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

import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.metric.ConnectorMetricsMgr;

/**
 * A Delta Lake INSERT that did not commit. {@link #isOutcomeUnknown()} says whether the data files may already be
 * referenced by the Delta log: when it does, they must be kept.
 */
public class DeltaLakeCommitException extends StarRocksConnectorException {
    private final boolean outcomeUnknown;
    private final String reason;

    private DeltaLakeCommitException(String message, Throwable cause, boolean outcomeUnknown, String reason) {
        super(message, cause);
        this.outcomeUnknown = outcomeUnknown;
        this.reason = reason;
    }

    /** The commit failed, or never started, and the log has no entry for the files: they can be deleted. */
    static DeltaLakeCommitException failed(String message, Throwable cause, String reason) {
        return new DeltaLakeCommitException(message, cause, false, reason);
    }

    /** An attempt to write the log entry ended without a known result: the rows may have been written. */
    static DeltaLakeCommitException outcomeUnknown(Throwable cause) {
        return new DeltaLakeCommitException("Delta Lake commit outcome unknown: the rows may have been written; "
                + "check the table before rerunning the statement. The data files were kept (" + cause.getMessage()
                + ")", cause, true, ConnectorMetricsMgr.REASON_COMMIT_OUTCOME_UNKNOWN);
    }

    public boolean isOutcomeUnknown() {
        return outcomeUnknown;
    }

    /** The {@code reason} label of the write metrics for this failure. */
    public String getReason() {
        return reason;
    }
}
