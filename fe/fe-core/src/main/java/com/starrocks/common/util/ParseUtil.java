// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.common.util;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ParseUtil {
    public static final String HEX_STRING = "0123456789ABCDEF";
    private static final byte[] HEX_ARRAY = "0123456789ABCDEF".getBytes(StandardCharsets.US_ASCII);

    private static ImmutableMap<String, Long> validDataVolumnUnitMultiplier =
            ImmutableMap.<String, Long>builder().put("B", 1L)
                    .put("K", 1024L)
                    .put("KB", 1024L)
                    .put("M", 1024L * 1024)
                    .put("MB", 1024L * 1024)
                    .put("G", 1024L * 1024 * 1024)
                    .put("GB", 1024L * 1024 * 1024)
                    .put("T", 1024L * 1024 * 1024 * 1024)
                    .put("TB", 1024L * 1024 * 1024 * 1024)
                    .put("P", 1024L * 1024 * 1024 * 1024 * 1024)
                    .put("PB", 1024L * 1024 * 1024 * 1024 * 1024).build();

    private static Pattern dataVolumnPattern = Pattern.compile("(\\d+)(\\D*)");

    public static long parseDataVolumeStr(String dataVolumeStr) {
        try {
            return analyzeDataVolume(dataVolumeStr);
        } catch (AnalysisException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Parsed byte size. Malformed input throws {@link IllegalArgumentException}.
     * A product that does not fit in a long throws {@link ArithmeticException}.
     */
    public static long parseDataVolumeBytes(String dataVolumeStr) {
        return parseDataVolumeBytes(dataVolumeStr, false);
    }

    /**
     * Byte size an older FE stored. The unit conversion multiplies with Java long
     * wraparound, which is what ALTER PIPE replay must reproduce so a follower
     * matches a leader that accepted the value.
     */
    public static long parseDataVolumeStrWithWrap(String dataVolumeStr) {
        return parseDataVolumeBytes(dataVolumeStr, true);
    }

    public static long analyzeDataVolume(String dataVolumeStr) throws AnalysisException {
        try {
            return parseDataVolumeBytes(dataVolumeStr);
        } catch (ArithmeticException e) {
            throw new AnalysisException("data volume overflow: " + dataVolumeStr);
        } catch (IllegalArgumentException e) {
            throw new AnalysisException(e.getMessage());
        }
    }

    private static long parseDataVolumeBytes(String dataVolumeStr, boolean wrapOnOverflow) {
        Matcher m = dataVolumnPattern.matcher(dataVolumeStr);
        if (!m.matches()) {
            throw new IllegalArgumentException("invalid data volume expression:" + dataVolumeStr);
        }
        final long dataVolumn;
        try {
            dataVolumn = Long.parseLong(m.group(1));
        } catch (NumberFormatException nfe) {
            throw new IllegalArgumentException("invalid data volume:" + m.group(1));
        }
        if (dataVolumn <= 0L) {
            throw new IllegalArgumentException("Data volume must larger than 0");
        }

        String unit = "B";
        String tmpUnit = m.group(2);
        if (!Strings.isNullOrEmpty(tmpUnit)) {
            unit = tmpUnit.toUpperCase();
        }
        if (!validDataVolumnUnitMultiplier.containsKey(unit)) {
            throw new IllegalArgumentException("invalid unit:" + tmpUnit);
        }
        long multiplier = validDataVolumnUnitMultiplier.get(unit);
        if (wrapOnOverflow) {
            return dataVolumn * multiplier;
        }
        return Math.multiplyExact(dataVolumn, multiplier);
    }

    public static long analyzeReplicaNumber(String replicaNumberStr) throws AnalysisException {
        long replicaNumber = 0;
        try {
            replicaNumber = Long.parseLong(replicaNumberStr);
        } catch (NumberFormatException nfe) {
            throw new AnalysisException("invalid data volumn:" + replicaNumberStr);
        }
        if (replicaNumber <= 0L) {
            throw new AnalysisException("Replica volumn must larger than 0");
        }
        return replicaNumber;
    }

    public static long analyzeLongValue(String value) throws AnalysisException {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new AnalysisException("invalid number: " + value);
        }
    }

    public static double analyzeDoubleValue(String value) throws AnalysisException {
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new AnalysisException("invalid number: " + value);
        }
    }

    public static boolean parseBooleanValue(String value, String name) {
        if (value.equalsIgnoreCase("ON")
                || value.equalsIgnoreCase("TRUE")
                || value.equalsIgnoreCase("1")) {
            return true;
        }
        if (value.equalsIgnoreCase("OFF")
                || value.equalsIgnoreCase("FALSE")
                || value.equalsIgnoreCase("0")) {
            return false;
        }
        ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE, name, value,
                "1, 0, on, off, true, or false (case insensitive)");
        return false;
    }

    private static byte charToByte(char c) {
        return (byte) HEX_STRING.indexOf(c);
    }

    public static byte[] hexStrToBytes(String hexStr) {
        String upperHexStr = hexStr.toUpperCase();
        int length = upperHexStr.length() / 2;
        char[] hexChars = upperHexStr.toCharArray();
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            int pos = i * 2;
            bytes[i] = (byte) (charToByte(hexChars[pos]) << 4 | (0xff & charToByte(hexChars[pos + 1])));
        }
        return bytes;
    }

    public static String bytesToHexStr(byte[] bytes) {
        byte[] hexChars = new byte[bytes.length * 2];
        for (int j = 0; j < bytes.length; j++) {
            int v = bytes[j] & 0xFF;
            hexChars[j * 2] = HEX_ARRAY[v >>> 4];
            hexChars[j * 2 + 1] = HEX_ARRAY[v & 0x0F];
        }
        return new String(hexChars, StandardCharsets.UTF_8);
    }

    public static String backquote(String str) {
        if (StringUtils.isEmpty(str)) {
            return str;
        }
        return "`" + str.replace("`", "``") + "`";
    }
}
