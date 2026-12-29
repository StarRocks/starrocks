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

import com.google.common.base.CharMatcher;
import com.google.common.base.Preconditions;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Queue;

/**
 * Tells whether a text contains any of a fixed set of ASCII keywords, ignoring case.
 * It is an Aho-Corasick automaton: one table lookup per character, however many keywords there are and
 * whatever the text looks like, so it can run over long statements on the query path.
 */
final class AsciiKeywordMatcher {
    private static final int ALPHABET_SIZE = 128;
    private static final char FOUND = Character.MAX_VALUE;

    // transitions[state * ALPHABET_SIZE + c]: the state after reading c, or FOUND when c completes a keyword
    private final char[] transitions;

    AsciiKeywordMatcher(Collection<String> keywords) {
        List<int[]> next = new ArrayList<>();
        BitSet accepting = new BitSet();
        buildTrie(keywords, next, accepting);
        linkFailures(next, accepting);
        this.transitions = flatten(next, accepting);
    }

    boolean containsAny(String text) {
        int state = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c >= ALPHABET_SIZE) {
                // a few non-ASCII letters have an ASCII lowercase, e.g. the Kelvin sign U+212A
                c = Character.toLowerCase(c);
                if (c >= ALPHABET_SIZE) {
                    state = 0;
                    continue;
                }
            }
            state = transitions[state * ALPHABET_SIZE + c];
            if (state == FOUND) {
                return true;
            }
        }
        return false;
    }

    // State 0 is the root; a transition to 0 stands for a missing edge until linkFailures fills it in.
    private static void buildTrie(Collection<String> keywords, List<int[]> next, BitSet accepting) {
        next.add(new int[ALPHABET_SIZE]);
        for (String keyword : keywords) {
            Preconditions.checkArgument(!keyword.isEmpty() && CharMatcher.ascii().matchesAllOf(keyword),
                    "not an ASCII keyword: %s", keyword);
            int state = 0;
            for (char c : keyword.toLowerCase(Locale.ROOT).toCharArray()) {
                if (next.get(state)[c] == 0) {
                    next.get(state)[c] = next.size();
                    next.add(new int[ALPHABET_SIZE]);
                }
                state = next.get(state)[c];
            }
            accepting.set(state);
        }
        Preconditions.checkArgument(next.size() < FOUND, "too many keywords");
    }

    // Breadth first, so the failure state of a state (its longest proper suffix in the trie) is complete before it.
    private static void linkFailures(List<int[]> next, BitSet accepting) {
        int[] failure = new int[next.size()];
        Queue<Integer> queue = new ArrayDeque<>();
        for (int child : next.get(0)) {
            if (child != 0) {
                queue.add(child);
            }
        }
        while (!queue.isEmpty()) {
            int state = queue.poll();
            int[] edges = next.get(state);
            int[] failureEdges = next.get(failure[state]);
            if (accepting.get(failure[state])) {
                accepting.set(state);
            }
            for (int c = 0; c < ALPHABET_SIZE; c++) {
                if (edges[c] == 0) {
                    edges[c] = failureEdges[c];
                } else {
                    failure[edges[c]] = failureEdges[c];
                    queue.add(edges[c]);
                }
            }
        }
    }

    private static char[] flatten(List<int[]> next, BitSet accepting) {
        char[] transitions = new char[next.size() * ALPHABET_SIZE];
        for (int state = 0; state < next.size(); state++) {
            for (char c = 0; c < ALPHABET_SIZE; c++) {
                int target = next.get(state)[Character.toLowerCase(c)];
                transitions[state * ALPHABET_SIZE + c] = accepting.get(target) ? FOUND : (char) target;
            }
        }
        return transitions;
    }
}
