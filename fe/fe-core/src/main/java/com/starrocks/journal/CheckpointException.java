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

package com.starrocks.journal;

public class CheckpointException extends Exception {
    // True if the node refused the checkpoint only because it is doing the other kind of checkpoint. The same
    // request can be accepted once that checkpoint ends.
    private final boolean nodeBusy;

    public CheckpointException(String msg) {
        this(msg, false);
    }

    public CheckpointException(String msg, boolean nodeBusy) {
        super(msg);
        this.nodeBusy = nodeBusy;
    }

    public boolean isNodeBusy() {
        return nodeBusy;
    }
}
