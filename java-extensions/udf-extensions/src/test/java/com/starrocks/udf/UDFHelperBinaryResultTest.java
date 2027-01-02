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

package com.starrocks.udf;

import com.starrocks.utils.Platform;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class UDFHelperBinaryResultTest {
    private static final byte GUARD = 0x7f;

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static void checkCopyRows(byte[][] rows, byte[] expected) throws Exception {
        Assertions.assertEquals(expected.length, UDFHelper.totalLength(rows));

        var field = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        field.setAccessible(true);
        sun.misc.Unsafe unsafe = (sun.misc.Unsafe) field.get(null);
        long addr = unsafe.allocateMemory(expected.length + 1);
        try {
            unsafe.putByte(addr + expected.length, GUARD);
            UDFHelper.copyRows(rows, addr);

            byte[] actual = new byte[expected.length];
            Platform.copyMemory(null, addr, actual, Platform.BYTE_ARRAY_OFFSET, actual.length);
            Assertions.assertArrayEquals(expected, actual);
            Assertions.assertEquals(GUARD, unsafe.getByte(addr + expected.length));
        } finally {
            unsafe.freeMemory(addr);
        }
    }

    @Test
    public void testCopyRows() throws Exception {
        byte[][] rows = {utf8("abc"), utf8(""), utf8("\u4e2d\u6587"), utf8(""), utf8("z")};
        checkCopyRows(rows, utf8("abc\u4e2d\u6587z"));
    }

    @Test
    public void testCopyEmptyRows() throws Exception {
        checkCopyRows(new byte[][] {utf8(""), utf8("")}, new byte[0]);
    }

    @Test
    public void testCopyRowLargerThanCopyThreshold() throws Exception {
        // Platform.copyMemory copies at most 1MB at a time.
        byte[] large = new byte[(2 << 20) + 3];
        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) (i * 31);
        }
        byte[] expected = new byte[large.length + 2];
        expected[0] = 'a';
        System.arraycopy(large, 0, expected, 1, large.length);
        expected[expected.length - 1] = 'b';
        checkCopyRows(new byte[][] {utf8("a"), large, utf8("b")}, expected);
    }

    @Test
    public void testTotalLengthOverflow() {
        // All rows share one array, so the test needs 1MB only.
        byte[][] rows = new byte[4097][];
        Arrays.fill(rows, new byte[1 << 20]);
        // 4097MB wraps around to 1MB as an int.
        Assertions.assertThrows(IllegalStateException.class, () -> UDFHelper.totalLength(rows));
        // 2048MB wraps around to a negative int.
        Assertions.assertThrows(IllegalStateException.class,
                () -> UDFHelper.totalLength(Arrays.copyOf(rows, 2048)));
        Assertions.assertEquals(2047 << 20, UDFHelper.totalLength(Arrays.copyOf(rows, 2047)));
    }
}
