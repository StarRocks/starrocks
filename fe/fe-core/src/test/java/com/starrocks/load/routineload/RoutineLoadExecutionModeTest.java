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

package com.starrocks.load.routineload;

import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class RoutineLoadExecutionModeTest {
    private final String savedDefault = Config.routine_load_default_execution_mode;

    @AfterEach
    public void tearDown() {
        Config.routine_load_default_execution_mode = savedDefault;
    }

    @Test
    public void testParse() throws AnalysisException {
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, RoutineLoadExecutionMode.parse("classic"));
        Assertions.assertEquals(RoutineLoadExecutionMode.COORDINATED, RoutineLoadExecutionMode.parse(" Coordinated "));
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> RoutineLoadExecutionMode.parse("fast"));
        Assertions.assertTrue(e.getMessage().contains("classic or coordinated"), e.getMessage());
        Assertions.assertThrows(AnalysisException.class, () -> RoutineLoadExecutionMode.parse(null));
    }

    @Test
    public void testAJobWithoutTheModeRunsClassic() {
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, RoutineLoadExecutionMode.fromJobProperty(null));
        // a value written by a newer version
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, RoutineLoadExecutionMode.fromJobProperty("other"));
        Assertions.assertEquals(RoutineLoadExecutionMode.COORDINATED,
                RoutineLoadExecutionMode.fromJobProperty("coordinated"));

        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "job", 10L, 20L, "127.0.0.1:9092", "topic1");
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, job.getExecutionMode());
        Map<String, String> jobProperties = Deencapsulation.getField(job, "jobProperties");
        jobProperties.put(RoutineLoadExecutionMode.PROPERTY, "coordinated");
        Assertions.assertEquals(RoutineLoadExecutionMode.COORDINATED, job.getExecutionMode());
    }

    @Test
    public void testTheDefaultOfNewJobs() {
        Config.routine_load_default_execution_mode = "coordinated";
        Assertions.assertEquals(RoutineLoadExecutionMode.COORDINATED, RoutineLoadExecutionMode.defaultForNewJob());
        Config.routine_load_default_execution_mode = "CLASSIC";
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, RoutineLoadExecutionMode.defaultForNewJob());
        Config.routine_load_default_execution_mode = "typo";
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, RoutineLoadExecutionMode.defaultForNewJob());
    }

    @Test
    public void testLoadIntervalBounds() {
        Assertions.assertEquals(5000, RoutineLoadExecutionMode.CLASSIC.getMinLoadIntervalMs());
        Assertions.assertEquals(5, RoutineLoadExecutionMode.CLASSIC.getMinLoadIntervalSecond());
        Assertions.assertEquals(10, RoutineLoadExecutionMode.CLASSIC.getDefaultLoadIntervalSecond());
        Assertions.assertEquals(200, RoutineLoadExecutionMode.COORDINATED.getMinLoadIntervalMs());
        Assertions.assertEquals(1, RoutineLoadExecutionMode.COORDINATED.getMinLoadIntervalSecond());
        Assertions.assertEquals(1, RoutineLoadExecutionMode.COORDINATED.getDefaultLoadIntervalSecond());
    }

    @Test
    public void testAClassicRoundOfACoordinatedJobRunsAtTheClassicMinimum() {
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "job", 10L, 20L, "127.0.0.1:9092", "topic1");
        Deencapsulation.setField(job, "taskSchedIntervalS", 1L);
        Map<String, String> jobProperties = Deencapsulation.getField(job, "jobProperties");
        jobProperties.put(RoutineLoadPropertyNames.LOAD_INTERVAL, "500ms");
        Assertions.assertEquals(500, job.getLoadIntervalMs());
        Assertions.assertEquals(5000, (long) Deencapsulation.invoke(job, "getClassicTaskSchedIntervalMs"));

        Deencapsulation.setField(job, "taskSchedIntervalS", 20L);
        // the stored value no longer matches, so the legacy seconds are in effect
        Assertions.assertEquals(20000, job.getLoadIntervalMs());
        Assertions.assertEquals(20000, (long) Deencapsulation.invoke(job, "getClassicTaskSchedIntervalMs"));
    }
}
