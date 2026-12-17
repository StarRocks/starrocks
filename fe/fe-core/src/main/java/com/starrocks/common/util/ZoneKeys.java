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

package com.starrocks.common.util;

import com.google.common.collect.ImmutableMap;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Stable 16-bit ids of time zones, the zone part of a TIMESTAMP WITH TIME ZONE value. FE and BE share
 * the same keys, generated from gensrc/script/zone_index.txt (see the rules there):
 * <ul>
 *   <li>0 is UTC;</li>
 *   <li>1 to 1681 are fixed offsets from -14:00 to +14:00, key = 841 + offset minutes (+00:00 is key 0);</li>
 *   <li>keys from 2048 are IANA region ids such as America/New_York.</li>
 * </ul>
 * The BE counterpart is be/src/base/time/zone_key.h and must resolve names the same way.
 */
public final class ZoneKeys {
    public static final short UTC_KEY = 0;
    public static final int MAX_OFFSET_MINUTES = 14 * 60;
    public static final short FIRST_REGION_KEY = (short) ZoneIndexData.FIRST_REGION_KEY;

    // Legacy tzdata ids that java.time does not accept as region ids, and the zones they link to since
    // tzdata 2024b. Their rules have been the same as the link target's for decades.
    private static final Map<String, String> LEGACY_REGION_IDS = ImmutableMap.of(
            "EST", "America/Panama",
            "HST", "Pacific/Honolulu",
            "MST", "America/Phoenix",
            "ROC", "Asia/Taipei");

    private static final Pattern OFFSET = Pattern.compile("([+-])(\\d{1,2}|\\d{2}:?\\d{2})");
    private static final String[] OFFSET_PREFIXES = {"utc", "gmt", "ut"};

    private static final Map<String, Short> NAME_TO_KEY;

    static {
        Map<String, Short> map = new HashMap<>();
        for (int i = 0; i < ZoneIndexData.REGION_IDS.length; i++) {
            String id = ZoneIndexData.REGION_IDS[i];
            if (id != null) {
                map.put(id.toLowerCase(Locale.ROOT), (short) (FIRST_REGION_KEY + i));
            }
        }
        // Ids that mean UTC have no key of their own and resolve to UTC_KEY, as in Trino.
        for (String id : ZoneIndexData.UTC_IDS) {
            map.put(id.toLowerCase(Locale.ROOT), UTC_KEY);
        }
        for (String[] alias : ZoneIndexData.ALIASES) {
            map.put(alias[0].toLowerCase(Locale.ROOT), map.get(alias[1].toLowerCase(Locale.ROOT)));
        }
        NAME_TO_KEY = map;
    }

    private ZoneKeys() {
    }

    /**
     * Resolves a zone name to its key. Accepts, case-insensitively, a region id such as "America/New_York",
     * UTC and its equivalents ("UTC", "Etc/UTC", "GMT", "Z", "Zulu", ...), an alias of a region id ("CST" is
     * Asia/Shanghai, as in StarRocks session time zones), or a fixed offset "+h", "+hh",
     * "+hhmm" or "+hh:mm" (or with "-"), optionally after "UTC", "GMT" or "UT", from -14:00 to +14:00.
     */
    public static OptionalInt fromString(String name) {
        if (name == null || name.isEmpty()) {
            return OptionalInt.empty();
        }
        if (name.charAt(0) == '+' || name.charAt(0) == '-') {
            return parseOffset(name);
        }
        String lower = name.toLowerCase(Locale.ROOT);
        Short key = NAME_TO_KEY.get(lower);
        if (key != null) {
            return OptionalInt.of(key);
        }
        for (String prefix : OFFSET_PREFIXES) {
            if (lower.length() > prefix.length() && lower.startsWith(prefix) &&
                    (lower.charAt(prefix.length()) == '+' || lower.charAt(prefix.length()) == '-')) {
                return parseOffset(lower.substring(prefix.length()));
            }
        }
        return OptionalInt.empty();
    }

    /** Key of a fixed offset in minutes, or empty if the offset is outside -14:00 to +14:00. */
    public static OptionalInt fromOffsetMinutes(int offsetMinutes) {
        if (offsetMinutes < -MAX_OFFSET_MINUTES || offsetMinutes > MAX_OFFSET_MINUTES) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(offsetMinutes == 0 ? UTC_KEY : MAX_OFFSET_MINUTES + 1 + offsetMinutes);
    }

    /**
     * Key of a java.time zone, or empty if it has none: an offset with seconds or outside -14:00 to +14:00,
     * or a region id that is not in the table.
     */
    public static OptionalInt fromZoneId(ZoneId zone) {
        if (zone instanceof ZoneOffset) {
            int seconds = ((ZoneOffset) zone).getTotalSeconds();
            return seconds % 60 != 0 ? OptionalInt.empty() : fromOffsetMinutes(seconds / 60);
        }
        return fromString(zone.getId());
    }

    public static boolean isValid(int key) {
        if (isFixedOffset(key)) {
            return true;
        }
        int index = key - FIRST_REGION_KEY;
        return index >= 0 && index < ZoneIndexData.REGION_IDS.length && ZoneIndexData.REGION_IDS[index] != null;
    }

    /** True for UTC and the fixed-offset keys, whose offset never changes. Implies isValid(key). */
    public static boolean isFixedOffset(int key) {
        // Key 841 would be +00:00, which is UTC_KEY instead, so it is not a key.
        return key >= UTC_KEY && key <= 2 * MAX_OFFSET_MINUTES + 1 && key != MAX_OFFSET_MINUTES + 1;
    }

    /** Offset in minutes of a fixed-offset key (0 for UTC). */
    public static int offsetMinutes(int key) {
        if (!isFixedOffset(key)) {
            throw new IllegalArgumentException("Not a fixed-offset zone key: " + key);
        }
        return key == UTC_KEY ? 0 : key - (MAX_OFFSET_MINUTES + 1);
    }

    /** Canonical name of a key: "UTC", an offset such as "+05:30" or "-08:00", or the region id. */
    public static String getName(int key) {
        if (!isValid(key)) {
            throw new IllegalArgumentException("Invalid zone key: " + key);
        }
        if (key == UTC_KEY) {
            return "UTC";
        }
        if (isFixedOffset(key)) {
            int minutes = offsetMinutes(key);
            int abs = Math.abs(minutes);
            return String.format(Locale.ROOT, "%c%02d:%02d", minutes < 0 ? '-' : '+', abs / 60, abs % 60);
        }
        return ZoneIndexData.REGION_IDS[key - FIRST_REGION_KEY];
    }

    /** The java.time zone of a key. */
    public static ZoneId toZoneId(int key) {
        if (key == UTC_KEY) {
            return ZoneOffset.UTC;
        }
        if (isFixedOffset(key)) {
            return ZoneOffset.ofTotalSeconds(offsetMinutes(key) * 60);
        }
        String id = getName(key);
        try {
            return ZoneId.of(id, LEGACY_REGION_IDS);
        } catch (DateTimeException e) {
            throw new IllegalStateException("Time zone " + id + " is not in this JVM's time zone database", e);
        }
    }

    static int numRegionKeys() {
        return ZoneIndexData.REGION_IDS.length;
    }

    private static OptionalInt parseOffset(String text) {
        Matcher m = OFFSET.matcher(text);
        if (!m.matches()) {
            return OptionalInt.empty();
        }
        String digits = m.group(2).replace(":", "");
        int hours;
        int minutes = 0;
        if (digits.length() <= 2) {
            hours = Integer.parseInt(digits);
        } else {
            hours = Integer.parseInt(digits.substring(0, 2));
            minutes = Integer.parseInt(digits.substring(2));
        }
        if (minutes >= 60) {
            return OptionalInt.empty();
        }
        int total = hours * 60 + minutes;
        return fromOffsetMinutes(m.group(1).equals("-") ? -total : total);
    }
}
