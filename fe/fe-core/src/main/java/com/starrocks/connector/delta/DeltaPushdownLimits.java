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

import java.time.LocalDateTime;

/** Literals that are not pushed into Delta Kernel's file skipping and partition pruning. */
public final class DeltaPushdownLimits {
    /**
     * Delta Kernel 4.3 reads DATE statistics and DATE / TIMESTAMP_NTZ partition values with {@code Date.valueOf} /
     * {@code Timestamp.valueOf}, in the hybrid Julian-Gregorian calendar. That keeps every date label except
     * 1582-10-05..14, which the hybrid calendar skips: those move 10 days later, so the kernel could skip a file or
     * partition holding a matching row. A literal at or after 1583 orders the same way against a moved value as
     * against the original, so only literals before 1583 are held back, for every column type; StarRocks then
     * evaluates them on the rows.
     */
    private static final LocalDateTime FIRST_SAFE = LocalDateTime.of(1583, 1, 1, 0, 0);

    private DeltaPushdownLimits() {
    }

    public static boolean beforeKernelCalendarSwitch(LocalDateTime value) {
        return value.isBefore(FIRST_SAFE);
    }
}
