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

package com.starrocks.common.util;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;

public class AsciiKeywordMatcherTest {

    @Test
    public void testAgreesWithSubstringSearch() {
        // A small alphabet makes keywords share prefixes, contain each other and overlap in the text.
        Random rnd = new Random(20261223L);
        int found = 0;
        int rounds = 20000;
        for (int round = 0; round < rounds; round++) {
            List<String> keywords = new ArrayList<>();
            for (int i = 0; i <= rnd.nextInt(5); i++) {
                keywords.add(randomText(rnd, "abC_", 2 + rnd.nextInt(5)));
            }
            String text = randomText(rnd, "aAbBcC_中", rnd.nextInt(40));
            String lower = text.toLowerCase(Locale.ROOT);
            boolean expected = keywords.stream().anyMatch(k -> lower.contains(k.toLowerCase(Locale.ROOT)));
            Assertions.assertEquals(expected, new AsciiKeywordMatcher(keywords).containsAny(text),
                    keywords + " in " + text);
            found += expected ? 1 : 0;
        }
        Assertions.assertTrue(found > rounds / 10 && found < rounds * 9 / 10, "found in " + found);
    }

    @Test
    public void testRejectsKeywordsItCannotMatch() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new AsciiKeywordMatcher(List.of("")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new AsciiKeywordMatcher(List.of("密码")));
    }

    private static String randomText(Random rnd, String alphabet, int length) {
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(alphabet.charAt(rnd.nextInt(alphabet.length())));
        }
        return sb.toString();
    }
}
