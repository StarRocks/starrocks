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

package com.starrocks.qe;

import com.starrocks.common.ErrorCode;
import com.starrocks.proto.PPlanFragmentCancelReason;

import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.BiConsumer;

/**
 * Cancellation handle bound to one logical statement, including the interval before parsing publishes
 * a {@link StmtExecutor}. Never reuse an instance across statements on a pooled connection.
 */
public final class StatementCancellation {
    public record CancelRequest(PPlanFragmentCancelReason cancelReason, String message) {
    }

    public static final class Cancelled extends CancellationException {
        private final PPlanFragmentCancelReason cancelReason;
        private final String reason;

        public Cancelled(PPlanFragmentCancelReason cancelReason, String reason) {
            super(formatMessage(cancelReason, reason));
            this.cancelReason = cancelReason == null ? PPlanFragmentCancelReason.USER_CANCEL : cancelReason;
            this.reason = reason == null ? "Query has been cancelled" : reason;
        }

        private static String formatMessage(PPlanFragmentCancelReason cancelReason, String reason) {
            String effectiveReason = reason == null ? "Query has been cancelled" : reason;
            if (cancelReason == PPlanFragmentCancelReason.TIMEOUT) {
                return effectiveReason;
            }
            return "Query has been cancelled: " + effectiveReason;
        }

        public PPlanFragmentCancelReason getCancelReason() {
            return cancelReason;
        }

        public String getReason() {
            return reason;
        }

        public void applyTo(QueryState state) {
            if (cancelReason == PPlanFragmentCancelReason.TIMEOUT) {
                state.setError(reason);
                state.setErrType(QueryState.ErrType.EXEC_TIME_OUT);
            } else {
                if (cancelReason == PPlanFragmentCancelReason.USER_CANCEL) {
                    state.setErrorCode(ErrorCode.ERR_QUERY_INTERRUPTED);
                }
                state.setError(getMessage());
            }
        }
    }

    private final UUID queryId;
    private volatile UUID subQueryId;
    private volatile String customQueryId;
    private volatile CancelRequest cancelRequest;
    private BiConsumer<PPlanFragmentCancelReason, String> cancelExecutor;
    private boolean detached;

    public StatementCancellation(UUID queryId) {
        this(queryId, null);
    }

    public StatementCancellation(UUID queryId, String customQueryId) {
        this.queryId = queryId;
        setCustomQueryId(customQueryId);
    }

    public UUID getQueryId() {
        return queryId;
    }

    void setSubQueryId(UUID subQueryId) {
        this.subQueryId = subQueryId;
    }

    void clearSubQueryId() {
        this.subQueryId = null;
    }

    void setCustomQueryId(String customQueryId) {
        if (customQueryId != null && !customQueryId.isEmpty()) {
            this.customQueryId = customQueryId;
        }
    }

    public boolean matches(String id) {
        return matchesQueryId(id);
    }

    boolean matchesQueryId(String id) {
        if (id == null) {
            return false;
        }
        if (queryId != null && queryId.toString().equals(id)) {
            return true;
        }
        UUID currentSubQueryId = subQueryId;
        return currentSubQueryId != null && currentSubQueryId.toString().equals(id);
    }

    boolean matchesCustomQueryId(String customId) {
        String current = customQueryId;
        return customId != null && !customId.isEmpty() && customId.equals(current);
    }

    boolean isCancelled() {
        return cancelRequest != null;
    }

    CancelRequest getCancelRequest() {
        return cancelRequest;
    }

    void attach(BiConsumer<PPlanFragmentCancelReason, String> target) {
        CancelRequest requested;
        synchronized (this) {
            if (detached) {
                return;
            }
            cancelExecutor = target;
            requested = cancelRequest;
        }
        if (requested != null) {
            target.accept(requested.cancelReason(), requested.message());
        }
    }

    void cancel(String message) {
        cancel(PPlanFragmentCancelReason.USER_CANCEL, message);
    }

    void cancel(PPlanFragmentCancelReason cancelReason, String message) {
        BiConsumer<PPlanFragmentCancelReason, String> target;
        CancelRequest effective;
        synchronized (this) {
            if (cancelRequest == null) {
                PPlanFragmentCancelReason effectiveReason =
                        cancelReason == null ? PPlanFragmentCancelReason.USER_CANCEL : cancelReason;
                String effectiveMessage = message == null ? "Query has been cancelled" : message;
                cancelRequest = new CancelRequest(effectiveReason, effectiveMessage);
            }
            effective = cancelRequest;
            target = cancelExecutor;
        }
        // Never invoke executor/coordinator cancellation while holding the publication monitor.
        if (target != null) {
            target.accept(effective.cancelReason(), effective.message());
        }
    }

    synchronized void detach() {
        detached = true;
        cancelExecutor = null;
        subQueryId = null;
    }

    public void check() {
        CancelRequest requested = cancelRequest;
        if (requested != null) {
            throw new Cancelled(requested.cancelReason(), requested.message());
        }
    }
}
