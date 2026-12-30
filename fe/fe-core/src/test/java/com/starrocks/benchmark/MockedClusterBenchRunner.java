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

package com.starrocks.benchmark;

import mockit.Mocked;
import org.mockito.Mockito;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.net.URISyntaxException;
import java.nio.file.Paths;

/**
 * Launches a JMH benchmark whose setup starts the mocked FE cluster (UtFrameUtils / PseudoCluster).
 *
 * <p>The mocked cluster needs the JMockit and Mockito java agents, which the FE UT run passes through the surefire
 * argLine. JMH runs each benchmark in a forked JVM that does not inherit them, so they are added here, located from
 * the jars on the current classpath rather than from a fixed local repository path.
 */
public final class MockedClusterBenchRunner {

    private MockedClusterBenchRunner() {
    }

    public static void run(Class<?> benchmarkClass) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(benchmarkClass.getName())
                .jvmArgsAppend(
                        "-javaagent:" + jarOf(Mocked.class),
                        "-javaagent:" + jarOf(Mockito.class),
                        "-Xmx4096m",
                        "-Duser.timezone=Asia/Shanghai")
                .build();
        new Runner(opt).run();
    }

    private static String jarOf(Class<?> clazz) {
        try {
            return Paths.get(clazz.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (URISyntaxException e) {
            throw new IllegalStateException("cannot locate the jar of " + clazz.getName(), e);
        }
    }
}
