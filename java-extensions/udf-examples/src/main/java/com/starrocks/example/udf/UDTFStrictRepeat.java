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

// Takes a primitive int, which cannot hold NULL: create it with "strict" = "true",
// so that a row with a NULL argument is not passed to process() and produces no rows.
public class UDTFStrictRepeat {
    public String[] process(String s, int times) {
        String[] out = new String[Math.max(times, 0)];
        for (int i = 0; i < out.length; i++) {
            out[i] = s;
        }
        return out;
    }
}
