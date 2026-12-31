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

package com.starrocks.load.pipe;

import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class PipePollIntervalReplayTest {

    @Test
    void testImageRoundTripKeepsTheDefaultPollInterval() {
        // The default is not among the stored properties.
        Pipe loaded = Pipe.fromJson(newPipe().toJson());

        Assertions.assertEquals(Config.pipe_default_poll_interval_s, loaded.getPollIntervalSecond());
    }

    @Test
    void testImageRoundTripKeepsAnExplicitPollInterval() {
        Pipe pipe = newPipe();
        pipe.processProperties(Map.of("poll_interval", "60"));

        Pipe loaded = Pipe.fromJson(pipe.toJson());

        Assertions.assertEquals(60, loaded.getPollIntervalSecond());
    }

    private static Pipe newPipe() {
        return new Pipe(new PipeId(1, 2), "p", new TableName("db", "t"),
                new FilePipeSource("s3://bucket/path", "csv", new HashMap<>()), "insert into t select * from files()");
    }
}
