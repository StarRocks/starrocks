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

package com.starrocks.sql.common;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import java.util.List;

/**
 * Return permutaion of a list of candidates. eg: inputs: [a, b], [c, d], [e, f], the result will be:
 * [a, c, e]
 * [a, c, f]
 * [a, d, e]
 * [a, d, f]
 * [b, c, e]
 * [b, c, f]
 * [b, d, e]
 * [b, d, f]
 *
 * @param <T>
 */
public class PermutationGenerator<T> {
    // Walked like an odometer, the last list turning fastest, so the next permutation never depends on the number
    // of permutations: that is the product of the list sizes, which overflows a long (16 lists of 16 candidates is
    // 2^64) while callers only take the first few.
    private final List<List<T>> lists;
    private final int[] indexes;
    private boolean hasNext;

    public PermutationGenerator(List<List<T>> lists) {
        this.lists = lists;
        this.indexes = new int[lists.size()];
        this.hasNext = lists.stream().noneMatch(List::isEmpty);
    }

    public boolean hasNext() {
        return hasNext;
    }

    public List<T> next() {
        Preconditions.checkState(hasNext);
        List<T> n = Lists.newArrayListWithCapacity(lists.size());
        for (int i = 0; i < lists.size(); i++) {
            n.add(lists.get(i).get(indexes[i]));
        }
        int i = lists.size() - 1;
        while (i >= 0 && ++indexes[i] == lists.get(i).size()) {
            indexes[i--] = 0;
        }
        hasNext = i >= 0;
        return n;
    }
}
