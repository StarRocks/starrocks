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
package com.starrocks.example.udf;

import java.nio.ByteBuffer;

// Takes a primitive long, which cannot hold NULL: create it with "strict" = "true",
// so that the rows with a NULL argument are not passed to update(), like SUM.
public class StrictLongSum {
    public static class State {
        long sum = 0;
        long count = 0;

        public int serializeLength() {
            return 16;
        }
    }

    public State create() {
        return new State();
    }

    public void destroy(State state) {
    }

    public void update(State state, long value) {
        state.sum += value;
        state.count++;
    }

    public void serialize(State state, ByteBuffer buffer) {
        buffer.putLong(state.sum);
        buffer.putLong(state.count);
    }

    public void merge(State state, ByteBuffer buffer) {
        state.sum += buffer.getLong();
        state.count += buffer.getLong();
    }

    // A group whose rows all have a NULL argument still gets here, with a state that update()
    // never saw: return NULL for it, like SUM.
    public Long finalize(State state) {
        return state.count == 0 ? null : state.sum;
    }
}
