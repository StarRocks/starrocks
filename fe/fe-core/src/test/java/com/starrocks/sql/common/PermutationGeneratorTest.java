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

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class PermutationGeneratorTest {
    @Test
    public void testPermutation() {
        List<List<Long>> ids = Lists.newArrayList();
        for (long i = 0; i < 5; i++) {
            List<Long> subIds = Lists.newArrayList();
            for (long j = 0; j < 10; j++) {
                subIds.add(j);
            }
            ids.add(subIds);
        }
        int count = 0;
        PermutationGenerator generator = new PermutationGenerator(ids);
        while (generator.hasNext()) {
            generator.next();
            ++count;
        }
        Assertions.assertEquals(100000, count);
    }

    @Test
    public void testOrderAndEmptyList() {
        PermutationGenerator<String> generator = new PermutationGenerator<>(
                List.of(List.of("a", "b"), List.of("c", "d"), List.of("e")));
        List<List<String>> all = Lists.newArrayList();
        while (generator.hasNext()) {
            all.add(generator.next());
        }
        Assertions.assertEquals(List.of(List.of("a", "c", "e"), List.of("a", "d", "e"), List.of("b", "c", "e"),
                List.of("b", "d", "e")), all);
        Assertions.assertFalse(new PermutationGenerator<>(List.of(List.of("a"), List.of())).hasNext());
        PermutationGenerator<String> empty = new PermutationGenerator<>(List.of());
        Assertions.assertTrue(empty.hasNext());
        Assertions.assertEquals(List.of(), empty.next());
        Assertions.assertFalse(empty.hasNext());
    }

    @Test
    public void testManyListsDoNotOverflow() {
        // 17 lists of 17 candidates are 17^17 permutations, more than a long holds: the product used to wrap to a
        // negative count and yield nothing, or at 20 lists to a count that made a step size 0 ("/ by zero") (RB-1175)
        for (int n : new int[] {16, 17, 20}) {
            List<List<Integer>> lists = Lists.newArrayList();
            for (int i = 0; i < n; i++) {
                List<Integer> candidates = Lists.newArrayList();
                for (int j = 0; j < n; j++) {
                    candidates.add(j);
                }
                lists.add(candidates);
            }
            PermutationGenerator<Integer> generator = new PermutationGenerator<>(lists);
            for (int k = 0; k < 8; k++) {
                Assertions.assertTrue(generator.hasNext());
                List<Integer> permutation = generator.next();
                Assertions.assertEquals(n, permutation.size());
                Assertions.assertEquals(k, permutation.get(n - 1));
            }
        }
    }
}
