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

package com.starrocks.common.profile;

import com.starrocks.common.util.RuntimeProfile;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

public class VarTracerTest {

    // A reused worker registers again for the next statement execution without closing: the estimate sequence must
    // restart there, and a fork must share the owner's sequence rather than start its own.
    @Test
    public void testStatementSequenceRestartsOnRegisterAndIsSharedWithForks() {
        Tracers.register();
        try {
            Assertions.assertEquals(1, Tracers.nextStatementSequence());
            Assertions.assertEquals(2, Tracers.nextStatementSequence());

            Tracers owner = Tracers.get();
            Tracers fork = owner.fork(false);
            Tracers.set(fork);
            try {
                Assertions.assertEquals(3, Tracers.nextStatementSequence());
            } finally {
                Tracers.set(owner);
            }

            // the next execution on the same worker: register again, without close
            Tracers.register();
            Assertions.assertEquals(1, Tracers.nextStatementSequence());
        } finally {
            Tracers.close();
        }
    }

    @Test
    public void testSameTimePointKeepsRecordOrder() {
        VarTracer tracer = new VarTracer();
        List<String> names = List.of("g.Table", "g.Requests", "g.IOTime", "g.Retries", "g.Slowest",
                "a", "z", "m", "b", "y");
        for (String name : names) {
            tracer.record(7, name, "v");
        }
        // recorded again later, all at one new time point: still in the order first recorded
        for (String name : names) {
            tracer.record(9, name, "v2");
        }
        Assertions.assertEquals(names,
                tracer.getAllVarsWithOrder().stream().map(v -> v.name).collect(Collectors.toList()));
    }

    // The forks of a Tracers share one VarTracer; forked tracers recording on several threads at once must keep
    // every var and leave the owner able to build its profile.
    @Test
    public void testForkedTracersRecordInParallel() throws Exception {
        Tracers.register();
        Tracers.init(Tracers.Mode.NONE, Tracers.Module.NONE, true, false);
        try {
            Tracers owner = Tracers.get();
            int threads = 8;
            int varsPerThread = 2000;
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Tracers fork = owner.fork(false);
                int id = t;
                Thread worker = new Thread(() -> {
                    Tracers.set(fork);
                    try {
                        start.await();
                        for (int i = 0; i < varsPerThread; i++) {
                            Tracers.record(Tracers.Module.EXTERNAL, "t" + id + ".v" + i, "x");
                            Tracers.count(Tracers.Module.EXTERNAL, "shared.counter", 1);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        Tracers.close();
                    }
                });
                worker.start();
                workers.add(worker);
            }
            start.countDown();
            for (Thread worker : workers) {
                worker.join();
            }

            List<Var<?>> vars = Tracers.getAllVars();
            Assertions.assertEquals(threads * varsPerThread + 1, vars.size());
            Var<?> counter = vars.stream().filter(v -> v.name.equals("shared.counter")).findFirst().orElseThrow();
            Assertions.assertEquals((long) threads * varsPerThread, counter.value);
            Tracers.toRuntimeProfile(new RuntimeProfile("planner"));
        } finally {
            Tracers.close();
        }
    }
}
