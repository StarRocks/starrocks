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

package com.starrocks.alter.reshard.presplit;

import com.starrocks.common.StarRocksException;

/**
 * A load source the data-tier sampler cannot read the way the load does. Recorded as an eligibility
 * skip under {@link #reason()}, never as a sampler failure.
 */
public final class PreSplitSourceUnsupportedException extends StarRocksException {
    private static final long serialVersionUID = 1L;

    private final SkipReason reason;

    public PreSplitSourceUnsupportedException(SkipReason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public SkipReason reason() {
        return reason;
    }
}
