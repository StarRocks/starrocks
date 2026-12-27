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

package com.starrocks.common.io;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class IOUtilsTest {
    private static final int BUFFER_BYTES = 8 * 1024;
    private static final int NO_SPEED_LIMIT = 0;

    private static byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        new Random(42).nextBytes(bytes);
        return bytes;
    }

    @Test
    public void testCopyBytesSyncsEachTimeAnIntervalIsWritten() throws Exception {
        byte[] input = randomBytes(100_000);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        List<Integer> writtenAtSync = new ArrayList<>();

        long copied = IOUtils.copyBytes(new ByteArrayInputStream(input), out, BUFFER_BYTES, NO_SPEED_LIMIT, false,
                32 * 1024, () -> writtenAtSync.add(out.size()));

        Assertions.assertEquals(input.length, copied);
        Assertions.assertArrayEquals(input, out.toByteArray());
        // 100000 bytes are three intervals of 32768 and a rest, which is left for the caller to sync.
        Assertions.assertEquals(List.of(32768, 65536, 98304), writtenAtSync);
    }

    /**
     * With an interval that is not a multiple of the buffer, a sync is made at the end of the write that passes
     * each multiple of the interval. What that write put beyond the multiple counts towards the next one:
     * 10240, 20480, 30720, 40960 and 51200 are passed at 16384, 24576, 32768, 40960 and 57344.
     */
    @Test
    public void testCopyBytesSyncsAtEachMultipleOfAnIntervalThatIsNotAMultipleOfTheBuffer() throws Exception {
        byte[] input = randomBytes(7 * BUFFER_BYTES);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        List<Integer> writtenAtSync = new ArrayList<>();

        long copied = IOUtils.copyBytes(new ByteArrayInputStream(input), out, BUFFER_BYTES, NO_SPEED_LIMIT, false,
                10 * 1024, () -> writtenAtSync.add(out.size()));

        Assertions.assertEquals(input.length, copied);
        Assertions.assertArrayEquals(input, out.toByteArray());
        Assertions.assertEquals(List.of(16384, 24576, 32768, 40960, 57344), writtenAtSync);
    }

    @Test
    public void testCopyBytesDoesNotSyncAnInputShorterThanTheInterval() throws Exception {
        byte[] input = randomBytes(10_000);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        AtomicInteger syncs = new AtomicInteger();

        long copied = IOUtils.copyBytes(new ByteArrayInputStream(input), out, BUFFER_BYTES, NO_SPEED_LIMIT, false,
                32 * 1024, syncs::incrementAndGet);

        Assertions.assertEquals(input.length, copied);
        Assertions.assertArrayEquals(input, out.toByteArray());
        Assertions.assertEquals(0, syncs.get());
    }

    @Test
    public void testCopyBytesDoesNotSyncWithoutAPositiveInterval() throws Exception {
        byte[] input = randomBytes(100_000);
        AtomicInteger syncs = new AtomicInteger();

        for (long interval : new long[] {0, -1}) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            long copied = IOUtils.copyBytes(new ByteArrayInputStream(input), out, BUFFER_BYTES, NO_SPEED_LIMIT, false,
                    interval, syncs::incrementAndGet);
            Assertions.assertEquals(input.length, copied);
            Assertions.assertArrayEquals(input, out.toByteArray());
        }
        Assertions.assertEquals(0, syncs.get());
    }

    /**
     * speed is in bytes per second: 100000 bytes take 400 ms at 250000 bytes per second.
     */
    @Test
    public void testCopyBytesLimitsTheSpeed() throws Exception {
        byte[] input = randomBytes(100_000);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        long startNs = System.nanoTime();
        long copied = IOUtils.copyBytes(new ByteArrayInputStream(input), out, BUFFER_BYTES, 250_000, false);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

        Assertions.assertEquals(input.length, copied);
        Assertions.assertArrayEquals(input, out.toByteArray());
        Assertions.assertTrue(elapsedMs >= 350, "copied in " + elapsedMs + " ms");
    }

    @Test
    public void testCopyBytesWithoutSyncCopiesTheInput() throws Exception {
        byte[] input = randomBytes(100_000);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        long copied = IOUtils.copyBytes(new ByteArrayInputStream(input), out, BUFFER_BYTES, NO_SPEED_LIMIT, false);

        Assertions.assertEquals(input.length, copied);
        Assertions.assertArrayEquals(input, out.toByteArray());
    }
}
