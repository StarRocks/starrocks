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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.OptionalInt;

public class ZoneKeysTest {

    private static int keyOf(String name) {
        OptionalInt key = ZoneKeys.fromString(name);
        Assertions.assertTrue(key.isPresent(), name);
        return key.getAsInt();
    }

    @Test
    public void testUtcEquivalents() {
        for (String name : List.of("UTC", "utc", "Etc/UTC", "Etc/UCT", "UCT", "Universal", "Zulu", "Z", "UT", "GMT",
                "GMT0", "Etc/GMT", "Etc/GMT+0", "Etc/GMT-0", "Greenwich", "+00:00", "-00:00", "+0", "UTC+00:00",
                "GMT-0")) {
            Assertions.assertEquals(ZoneKeys.UTC_KEY, keyOf(name), name);
        }
        Assertions.assertEquals("UTC", ZoneKeys.getName(ZoneKeys.UTC_KEY));
        Assertions.assertEquals(ZoneOffset.UTC, ZoneKeys.toZoneId(ZoneKeys.UTC_KEY));
    }

    @Test
    public void testFixedOffsets() {
        Assertions.assertEquals(841 + 330, keyOf("+05:30"));
        Assertions.assertEquals(841 + 330, keyOf("+0530"));
        Assertions.assertEquals(841 + 330, keyOf("UTC+05:30"));
        Assertions.assertEquals(841 - 480, keyOf("-08:00"));
        Assertions.assertEquals(841 - 480, keyOf("-8"));
        Assertions.assertEquals(841 - 480, keyOf("GMT-08"));
        Assertions.assertEquals(1, keyOf("-14:00"));
        Assertions.assertEquals(1681, keyOf("+14:00"));

        Assertions.assertEquals("+05:30", ZoneKeys.getName(keyOf("+0530")));
        Assertions.assertEquals("-08:00", ZoneKeys.getName(keyOf("-8")));
        Assertions.assertEquals(ZoneOffset.ofHoursMinutes(5, 30), ZoneKeys.toZoneId(keyOf("+05:30")));
        Locale defaultLocale = Locale.getDefault();
        try {
            // Names must not depend on the JVM locale, e.g. one with non-ASCII digits.
            Locale.setDefault(Locale.forLanguageTag("ar-EG"));
            Assertions.assertEquals("+05:30", ZoneKeys.getName(keyOf("+05:30")));
        } finally {
            Locale.setDefault(defaultLocale);
        }

        for (String bad : List.of("+14:01", "-15", "+05:60", "+5:30", "+123", "+05:3", "+", "05:30", "UTC+",
                "UTC+x")) {
            Assertions.assertFalse(ZoneKeys.fromString(bad).isPresent(), bad);
        }

        for (int minutes = -ZoneKeys.MAX_OFFSET_MINUTES; minutes <= ZoneKeys.MAX_OFFSET_MINUTES; minutes++) {
            int key = ZoneKeys.fromOffsetMinutes(minutes).getAsInt();
            Assertions.assertTrue(ZoneKeys.isValid(key));
            Assertions.assertTrue(ZoneKeys.isFixedOffset(key));
            Assertions.assertEquals(minutes, ZoneKeys.offsetMinutes(key));
            Assertions.assertEquals(key, keyOf(ZoneKeys.getName(key)));
            Assertions.assertEquals(key, ZoneKeys.fromZoneId(ZoneKeys.toZoneId(key)).getAsInt());
        }
        Assertions.assertFalse(ZoneKeys.fromOffsetMinutes(ZoneKeys.MAX_OFFSET_MINUTES + 1).isPresent());
        // +00:00 resolves to UTC, so its slot in the offset range is never a valid key.
        Assertions.assertFalse(ZoneKeys.isValid(ZoneKeys.MAX_OFFSET_MINUTES + 1));
        Assertions.assertFalse(ZoneKeys.isFixedOffset(ZoneKeys.MAX_OFFSET_MINUTES + 1));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> ZoneKeys.offsetMinutes(ZoneKeys.MAX_OFFSET_MINUTES + 1));
        Assertions.assertFalse(ZoneKeys.fromZoneId(ZoneOffset.ofHoursMinutesSeconds(5, 30, 15)).isPresent());
    }

    @Test
    public void testRegions() {
        int newYork = keyOf("America/New_York");
        Assertions.assertTrue(newYork >= ZoneKeys.FIRST_REGION_KEY);
        Assertions.assertFalse(ZoneKeys.isFixedOffset(newYork));
        Assertions.assertEquals("America/New_York", ZoneKeys.getName(newYork));
        Assertions.assertEquals(newYork, keyOf("AMERICA/NEW_YORK"));
        Assertions.assertEquals(newYork, ZoneKeys.fromZoneId(ZoneId.of("America/New_York")).getAsInt());
        // IANA Etc/GMT+5 is UTC-05:00. It is a region id, not the offset +05:00.
        Assertions.assertNotEquals(keyOf("Etc/GMT+5"), keyOf("+05:00"));

        for (String bad : List.of("", "America/Nowhere", "SystemV/EST5", "America/New_York ", "Mars/Olympus")) {
            Assertions.assertFalse(ZoneKeys.fromString(bad).isPresent(), bad);
        }
        Assertions.assertFalse(ZoneKeys.fromString(null).isPresent());
        Assertions.assertFalse(ZoneKeys.isValid(ZoneKeys.FIRST_REGION_KEY - 1));
        Assertions.assertFalse(ZoneKeys.isValid(ZoneKeys.FIRST_REGION_KEY + ZoneKeys.numRegionKeys()));
        Assertions.assertFalse(ZoneKeys.isValid(-1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> ZoneKeys.getName(-1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> ZoneKeys.offsetMinutes(newYork));
    }

    @Test
    public void testAliases() {
        // CST is Asia/Shanghai, as in StarRocks session time zones (TimeUtils.TIME_ZONE_ALIAS_MAP).
        Assertions.assertEquals(keyOf("Asia/Shanghai"), keyOf("CST"));
        Assertions.assertEquals(keyOf("Asia/Shanghai"), keyOf("cst"));
        Assertions.assertEquals("Asia/Shanghai", ZoneKeys.getName(keyOf("CST")));
        Assertions.assertEquals(TimeUtils.getOrSystemTimeZone("CST").toZoneId(), ZoneKeys.toZoneId(keyOf("CST")));
    }

    // Keys are persisted, so the keys of existing ids must never change. These are spot checks of the
    // first and last ids of the initial table. The BE test checks the same keys.
    @Test
    public void testKeysAreStable() {
        Assertions.assertEquals(2048, keyOf("Africa/Abidjan"));
        Assertions.assertEquals("Africa/Abidjan", ZoneKeys.getName(2048));
        Assertions.assertEquals(2621, keyOf("WET"));
        Assertions.assertEquals(2625, keyOf("ROC"));
        Assertions.assertEquals("ROC", ZoneKeys.getName(2625));
    }

    // Every region key must round-trip through its name and be a zone this JVM knows.
    @Test
    public void testAllRegionKeys() {
        for (int i = 0; i < ZoneKeys.numRegionKeys(); i++) {
            int key = ZoneKeys.FIRST_REGION_KEY + i;
            if (!ZoneKeys.isValid(key)) {
                continue;
            }
            String name = ZoneKeys.getName(key);
            Assertions.assertEquals(key, keyOf(name), name);
            Assertions.assertNotNull(ZoneKeys.toZoneId(key), name);
        }
    }

    @Test
    public void testLegacyRegionIds() {
        Assertions.assertEquals(ZoneId.of("Asia/Taipei"), ZoneKeys.toZoneId(keyOf("ROC")));
        Assertions.assertEquals(ZoneId.of("America/Panama"), ZoneKeys.toZoneId(keyOf("EST")));
        // EST keeps its own key: it is a distinct id, even though its rules match America/Panama.
        Assertions.assertNotEquals(keyOf("America/Panama"), keyOf("EST"));
    }

    @Test
    public void testDaylightSavingFallBack() {
        ZoneId newYork = ZoneKeys.toZoneId(keyOf("America/New_York"));
        // 2026-11-01 05:30:00Z and 06:30:00Z are both 01:30 in New York (the DST fall-back hour).
        LocalDateTime first = LocalDateTime.ofInstant(
                LocalDateTime.of(2026, 11, 1, 5, 30).toInstant(ZoneOffset.UTC), newYork);
        LocalDateTime second = LocalDateTime.ofInstant(
                LocalDateTime.of(2026, 11, 1, 6, 30).toInstant(ZoneOffset.UTC), newYork);
        Assertions.assertEquals(LocalDateTime.of(2026, 11, 1, 1, 30), first);
        Assertions.assertEquals(first, second);
    }
}
