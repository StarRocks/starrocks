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

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class UDFHelperByteBufferTest {
    private static ByteBuffer utf8(String s) {
        return ByteBuffer.wrap(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String text(Object buffer) {
        return StandardCharsets.UTF_8.decode(((ByteBuffer) buffer).duplicate()).toString();
    }

    private static ByteBuffer offsets(int... values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * 4).order(ByteOrder.LITTLE_ENDIAN);
        for (int value : values) {
            buf.putInt(value);
        }
        return buf.flip();
    }

    @Test
    public void testCreate() {
        // "ab", "", "\u4e2d"
        Object[] res = UDFHelper.createByteBufferArray(3, false, null, offsets(0, 2, 2, 5), utf8("ab\u4e2d"));
        // The call stub takes a ByteBuffer[].
        Assertions.assertEquals(ByteBuffer[].class, res.getClass());
        Assertions.assertEquals("ab", text(res[0]));
        Assertions.assertEquals("", text(res[1]));
        Assertions.assertEquals("\u4e2d", text(res[2]));

        ByteBuffer last = (ByteBuffer) res[2];
        Assertions.assertEquals(0, last.position());
        Assertions.assertEquals(3, last.capacity());
        Assertions.assertEquals((byte) 0xe4, last.get(0));
        Assertions.assertTrue(last.isReadOnly());
        Assertions.assertFalse(last.hasArray());
        Assertions.assertThrows(ReadOnlyBufferException.class, () -> last.put(0, (byte) 1));
        Assertions.assertThrows(IndexOutOfBoundsException.class, () -> last.get(3));
    }

    @Test
    public void testCreateWithNulls() {
        ByteBuffer nulls = ByteBuffer.wrap(new byte[] {0, 1, 0});
        Object[] res = UDFHelper.createByteBufferArray(3, false, nulls, offsets(0, 1, 1, 2), utf8("ab"));
        Assertions.assertEquals("a", text(res[0]));
        Assertions.assertNull(res[1]);
        Assertions.assertEquals("b", text(res[2]));
    }

    @Test
    public void testCreateConst() {
        // Only the first value of the column is used.
        Object[] res = UDFHelper.createByteBufferArray(3, true, null, offsets(0, 2, 3), utf8("abc"));
        Assertions.assertEquals(3, res.length);
        // Reading the buffer of a row does not change the next row.
        for (Object row : res) {
            ByteBuffer buf = (ByteBuffer) row;
            Assertions.assertEquals(2, buf.remaining());
            Assertions.assertEquals('a', buf.get());
            Assertions.assertEquals('b', buf.get());
        }
    }

    private static String write(ByteBuffer[] rows, byte[] nulls, int[] ends) throws Exception {
        int total = UDFHelper.fillByteBufferOffsets(rows, nulls, ends);
        var field = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        field.setAccessible(true);
        sun.misc.Unsafe unsafe = (sun.misc.Unsafe) field.get(null);
        long addr = unsafe.allocateMemory(total + 1);
        try {
            unsafe.putByte(addr + total, (byte) 0x7f);
            UDFHelper.copyByteBuffers(rows, ends, addr);
            Assertions.assertEquals((byte) 0x7f, unsafe.getByte(addr + total));
            byte[] res = new byte[total];
            Platform.copyMemory(null, addr, res, Platform.BYTE_ARRAY_OFFSET, total);
            return new String(res, StandardCharsets.UTF_8);
        } finally {
            unsafe.freeMemory(addr);
        }
    }

    @Test
    public void testResult() throws Exception {
        ByteBuffer part = utf8("xabcx");
        part.position(1).limit(4);
        ByteBuffer direct = ByteBuffer.allocateDirect(3).put(utf8("def")).flip();
        ByteBuffer[] rows = {part, null, utf8("\u4e2d").asReadOnlyBuffer(), utf8(""), direct, part};
        byte[] nulls = new byte[rows.length];
        int[] ends = new int[rows.length];
        Assertions.assertEquals("abc\u4e2ddefabc", write(rows, nulls, ends));
        Assertions.assertArrayEquals(new byte[] {0, 1, 0, 0, 0, 0}, nulls);
        Assertions.assertArrayEquals(new int[] {3, 3, 6, 6, 9, 12}, ends);
        // The buffers are not changed.
        Assertions.assertEquals(1, part.position());
        Assertions.assertEquals(4, part.limit());
        Assertions.assertEquals(3, direct.remaining());
    }

    @Test
    public void testResultWithoutBytes() throws Exception {
        ByteBuffer[] rows = {null, utf8("")};
        byte[] nulls = new byte[2];
        Assertions.assertEquals("", write(rows, nulls, new int[2]));
        Assertions.assertArrayEquals(new byte[] {1, 0}, nulls);
    }

    @Test
    public void testResultTooLarge() {
        ByteBuffer large = ByteBuffer.allocate(1 << 20);
        ByteBuffer[] rows = new ByteBuffer[4097];
        Arrays.fill(rows, large);
        Assertions.assertThrows(IllegalStateException.class,
                () -> UDFHelper.fillByteBufferOffsets(rows, new byte[rows.length], new int[rows.length]));
    }

    public static class Prefix {
        public ByteBuffer evaluate(ByteBuffer s, Integer n) {
            return s == null ? null : s.slice(0, Math.min(n, s.remaining()));
        }
    }

    @Test
    public void testCallStub() throws Exception {
        Method evaluate = Prefix.class.getMethod("evaluate", ByteBuffer.class, Integer.class);
        byte[] code = CallStubGenerator.generateScalarCallStub(Prefix.class, evaluate);
        String name = CallStubGenerator.CLAZZ_NAME.replace("/", ".");
        Class<?> stub = new CallStubGeneratorTest.TestClassLoader(name, code).loadClass(name);
        Method batchCall = null;
        for (Method m : stub.getDeclaredMethods()) {
            if (m.getName().equals("batchCallV")) {
                batchCall = m;
            }
        }
        ByteBuffer nulls = ByteBuffer.wrap(new byte[] {0, 1, 0});
        Object[] args = UDFHelper.createByteBufferArray(3, false, nulls, offsets(0, 3, 3, 4), utf8("abcd"));
        Object res = batchCall.invoke(null, 3, new Prefix(), args, new Integer[] {2, 2, 2});
        Assertions.assertEquals(ByteBuffer[].class, res.getClass());
        ByteBuffer[] rows = (ByteBuffer[]) res;
        Assertions.assertEquals("ab", text(rows[0]));
        Assertions.assertNull(rows[1]);
        Assertions.assertEquals("d", text(rows[2]));
    }
}
