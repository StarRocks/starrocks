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


package com.starrocks.leader;

import com.starrocks.common.Config;
import com.starrocks.common.InvalidMetaDirException;
import com.starrocks.persist.ImageFormatVersion;
import com.starrocks.utframe.MockImageSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class MetaHelperTest {

    private String testDir = "meta_dir_test_" + UUID.randomUUID();

    @AfterEach
    public void teardown() {
        deleteDir(new File(testDir));
    }

    @Test
    public void testImageExistBDBNotExist() {
        assertThrows(InvalidMetaDirException.class, () -> {
            Config.start_with_incomplete_meta = false;
            Config.meta_dir = testDir + "/meta";
            mkdir(Config.meta_dir + "/image/v2");
            File file = new File(Config.meta_dir + "/image/v2/image.123");
            Assertions.assertTrue(file.createNewFile());

            try {
                MetaHelper.checkMetaDir();
            } finally {
                deleteDir(new File(testDir + "/"));
            }
        });
    }

    @Test
    public void testImageExistBDBNotExistWithConfig() throws IOException,
            InvalidMetaDirException {
        Config.start_with_incomplete_meta = true;
        Config.meta_dir = testDir + "/meta";
        mkdir(Config.meta_dir + "/image");
        File file = new File(Config.meta_dir + "/image/image.123");
        Assertions.assertTrue(file.createNewFile());

        try {
            MetaHelper.checkMetaDir();
        } finally {
            deleteDir(new File(testDir + "/"));
        }
    }

    @Test
    public void testImageExistBDBExist() throws IOException,
            InvalidMetaDirException {
        Config.start_with_incomplete_meta = false;
        Config.meta_dir = testDir + "/meta";
        mkdir(Config.meta_dir + "/image");
        File fileImage = new File(Config.meta_dir + "/image/image.123");
        Assertions.assertTrue(fileImage.createNewFile());
        mkdir(Config.meta_dir + "/bdb");
        File fileBDB = new File(Config.meta_dir + "/bdb/EF889.jdb");
        Assertions.assertTrue(fileBDB.createNewFile());

        try {
            MetaHelper.checkMetaDir();
        } finally {
            deleteDir(new File(testDir + "/"));
        }
    }

    @Test
    public void testImageNotExistBDBExist() throws IOException,
            InvalidMetaDirException {
        Config.start_with_incomplete_meta = false;
        Config.meta_dir = testDir + "/meta";
        mkdir(Config.meta_dir + "/bdb");
        File file = new File(Config.meta_dir + "/bdb/EF889.jdb");
        Assertions.assertTrue(file.createNewFile());

        try {
            MetaHelper.checkMetaDir();
        } finally {
            deleteDir(new File(testDir + "/"));
        }
    }

    private void mkdir(String targetDir) {
        File dir = new File(targetDir);
        if (dir.exists()) {
            deleteDir(dir);
        }
        dir.mkdirs();
    }

    private void deleteDir(File dir) {
        if (!dir.exists()) {
            return;
        }
        if (dir.isFile()) {
            dir.delete();
        } else {
            for (File file : dir.listFiles()) {
                deleteDir(file);
            }
        }
        dir.delete();
    }

    @Test
    public void testGetImageFileDir() {
        Assertions.assertEquals(Config.meta_dir + "/image/v2", MetaHelper.getImageFileDir(true));
        Assertions.assertEquals(Config.meta_dir + "/image/starmgr", MetaHelper.getImageFileDir(false));
        Assertions.assertEquals(Config.meta_dir + "/image",
                MetaHelper.getImageFileDir("", ImageFormatVersion.v1));
        Assertions.assertEquals(Config.meta_dir + "/image/starmgr",
                MetaHelper.getImageFileDir("/starmgr", ImageFormatVersion.v1));
        Assertions.assertEquals(Config.meta_dir + "/image/v2",
                MetaHelper.getImageFileDir("", ImageFormatVersion.v2));
        Assertions.assertEquals(Config.meta_dir + "/image/starmgr/v2",
                MetaHelper.getImageFileDir("/starmgr", ImageFormatVersion.v2));
    }

    /**
     * An image is synced while it is written, so that the force() at the end has less than one interval left
     * to write. With an interval shorter than the image, the part file is synced several times before the
     * image is complete. The image that is published is the same.
     */
    @Test
    public void testDownloadImageFileSyncsWhileItWrites() throws Exception {
        byte[] image = new byte[3 * 1024 * 1024 + 4096];
        new Random(7).nextBytes(image);
        String checksum = MockImageSource.checksum(image);
        File dir = newImageDir();
        int interval = Config.image_download_sync_interval_mb;
        Config.image_download_sync_interval_mb = 1;
        try (MockImageSource source = new MockImageSource(image, checksum, 147304, ImageFormatVersion.v2)) {
            MetaHelper.downloadImageFile(source.imageUrl(), 5000, "147304", dir);
        } finally {
            Config.image_download_sync_interval_mb = interval;
        }
        Assertions.assertArrayEquals(image, Files.readAllBytes(new File(dir, "image.147304").toPath()));
        Assertions.assertEquals(checksum, Files.readString(new File(dir, "checksum.147304").toPath()));
        Assertions.assertFalse(new File(dir, "image.147304" + MetaHelper.PART_SUFFIX).exists());
    }

    /**
     * image_download_speed_limit_mb_per_second is in MB per second: the 256 KB of the image take a quarter of
     * a second at 1 MB per second.
     */
    @Test
    public void testDownloadImageFileLimitsTheSpeed() throws Exception {
        byte[] image = MockImageSource.imageBytes();
        String checksum = MockImageSource.checksum(image);
        File dir = newImageDir();
        int limit = Config.image_download_speed_limit_mb_per_second;
        Config.image_download_speed_limit_mb_per_second = 1;
        long elapsedMs;
        try (MockImageSource source = new MockImageSource(image, checksum, 147304, ImageFormatVersion.v2)) {
            long startNs = System.nanoTime();
            MetaHelper.downloadImageFile(source.imageUrl(), 5000, "147304", dir);
            elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        } finally {
            Config.image_download_speed_limit_mb_per_second = limit;
        }
        Assertions.assertTrue(elapsedMs >= 200, "downloaded in " + elapsedMs + " ms");
        Assertions.assertArrayEquals(image, Files.readAllBytes(new File(dir, "image.147304").toPath()));
    }

    /**
     * An FE that downloads an image from its helper node at startup does not limit the speed: the 3 MB of the
     * image would take three seconds at 1 MB per second.
     */
    @Test
    public void testDownloadImageFileDoesNotLimitTheSpeedWhenAskedNotTo() throws Exception {
        byte[] image = new byte[3 * 1024 * 1024];
        new Random(7).nextBytes(image);
        String checksum = MockImageSource.checksum(image);
        File dir = newImageDir();
        int limit = Config.image_download_speed_limit_mb_per_second;
        Config.image_download_speed_limit_mb_per_second = 1;
        long elapsedMs;
        try (MockImageSource source = new MockImageSource(image, checksum, 147304, ImageFormatVersion.v2)) {
            long startNs = System.nanoTime();
            MetaHelper.downloadImageFile(source.imageUrl(), 5000, "147304", dir, false);
            elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        } finally {
            Config.image_download_speed_limit_mb_per_second = limit;
        }
        Assertions.assertTrue(elapsedMs < 2000, "downloaded in " + elapsedMs + " ms");
        Assertions.assertArrayEquals(image, Files.readAllBytes(new File(dir, "image.147304").toPath()));
    }

    /**
     * 0 turns either of them off: the image is synced only once, at the end, and its speed is not limited.
     */
    @Test
    public void testDownloadImageFileWithoutSyncIntervalAndSpeedLimit() throws Exception {
        byte[] image = MockImageSource.imageBytes();
        String checksum = MockImageSource.checksum(image);
        File dir = newImageDir();
        int interval = Config.image_download_sync_interval_mb;
        int limit = Config.image_download_speed_limit_mb_per_second;
        Config.image_download_sync_interval_mb = 0;
        Config.image_download_speed_limit_mb_per_second = 0;
        try (MockImageSource source = new MockImageSource(image, checksum, 147304, ImageFormatVersion.v2)) {
            MetaHelper.downloadImageFile(source.imageUrl(), 5000, "147304", dir);
        } finally {
            Config.image_download_sync_interval_mb = interval;
            Config.image_download_speed_limit_mb_per_second = limit;
        }
        Assertions.assertArrayEquals(image, Files.readAllBytes(new File(dir, "image.147304").toPath()));
        Assertions.assertEquals(checksum, Files.readString(new File(dir, "checksum.147304").toPath()));
    }

    private File newImageDir() {
        File dir = new File(testDir, "image/v2");
        Assertions.assertTrue(dir.mkdirs());
        return dir;
    }
}
