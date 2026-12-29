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

package com.starrocks.qe.scheduler.slot;

import java.util.function.Predicate;

/**
 * The algorithm/queue for slot schedule
 */
interface SlotScheduleAlgorithm {

    int size();

    default boolean isEmpty() {
        return size() == 0;
    }

    void add(SlotSelectionStrategyV2.SlotContext slotContext);

    boolean remove(SlotSelectionStrategyV2.SlotContext slotContext);

    SlotSelectionStrategyV2.SlotContext poll();

    SlotSelectionStrategyV2.SlotContext peak();

    void consume(SlotSelectionStrategyV2.SlotContext slotContext);

    SlotSelectionStrategyV2.SlotContext peak(Predicate<SlotSelectionStrategyV2.SlotContext> predicate);

}
