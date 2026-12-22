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

import com.starrocks.proto.PPlanFragmentCancelReason;

/**
 * Lightweight monitor used to transfer cancellation cleanup responsibility during initial fragment
 * deployment without blocking the cancelling thread on {@code DefaultCoordinator.lock}.
 * This monitor never covers scheduling or RPC waits.
 */
final class DeploymentCancellation {
    private volatile StatementCancellation.CancelRequest cancelRequest;
    private boolean deploying;

    boolean requested() {
        return cancelRequest != null;
    }

    StatementCancellation.CancelRequest getCancelRequest() {
        return cancelRequest;
    }

    synchronized boolean begin() {
        if (requested()) {
            return false;
        }
        deploying = true;
        return true;
    }

    // Returns true only when an active deployment owner is currently inside deliverExecFragments
    // and will complete cancellation on exit. When deploying is false, the caller keeps responsibility.
    synchronized boolean deferToOwner(PPlanFragmentCancelReason cancelReason, String message) {
        if (cancelRequest == null) {
            PPlanFragmentCancelReason effectiveReason =
                    cancelReason == null ? PPlanFragmentCancelReason.USER_CANCEL : cancelReason;
            String effectiveMessage = message == null ? "Query has been cancelled" : message;
            cancelRequest = new StatementCancellation.CancelRequest(effectiveReason, effectiveMessage);
        }
        return deploying;
    }

    synchronized StatementCancellation.CancelRequest finish() {
        deploying = false;
        return cancelRequest;
    }

    synchronized void reset() {
        cancelRequest = null;
        deploying = false;
    }
}
