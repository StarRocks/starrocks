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

package com.starrocks.backup;

import com.starrocks.fs.HdfsUtil;
import org.apache.commons.codec.digest.DigestUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

public class SnapshotDetailsTest {
    private static final String TS = "2026-01-01-10-00-00-000";
    private static final byte[] JOB_INFO = ("{\"name\":\"snap\",\"database\":\"db1\",\"id\":1,\"backup_time\":1,"
            + "\"backup_objects\":{},\"backup_result\":\"succeed\",\"cluster_id\":42}").getBytes(StandardCharsets.UTF_8);

    private Repository repository(Path backupDir) {
        BlobStorage storage = new BlobStorage("", Map.of(), false) {
            @Override
            public Status list(String remotePath, List<RemoteFile> result) {
                String name = Repository.PREFIX_JOB_INFO + TS + "." + DigestUtils.md5Hex(JOB_INFO);
                result.add(new RemoteFile(name, true, JOB_INFO.length));
                return Status.OK;
            }
        };
        return new Repository(1, "repo", false, "hdfs://backup", storage) {
            @Override
            Path getJobInfoDir() {
                return backupDir;
            }
        };
    }

    @Test
    public void testSnapshotDetailsWithoutBackupDirectory(@TempDir Path tmp) throws Exception {
        assertSnapshotDetails(tmp.resolve("backup"));
    }

    @Test
    public void testSnapshotDetailsWithSymlinkedBackupDirectory(@TempDir Path tmp) throws Exception {
        Path target = Files.createDirectory(tmp.resolve("storage"));
        Path backupDir = Files.createSymbolicLink(tmp.resolve("backup"), target);
        assertSnapshotDetails(backupDir);
        Assertions.assertTrue(Files.isSymbolicLink(backupDir));
        Assertions.assertTrue(Files.isSameFile(target, backupDir));
    }

    private void assertSnapshotDetails(Path backupDir) throws Exception {
        Repository repo = repository(backupDir);
        HdfsUtil.HdfsReader reader = Mockito.mock(HdfsUtil.HdfsReader.class);
        Mockito.when(reader.read(JOB_INFO.length)).thenReturn(JOB_INFO);
        try (MockedStatic<HdfsUtil> hdfs = Mockito.mockStatic(HdfsUtil.class)) {
            hdfs.when(() -> HdfsUtil.openHdfsReader(Mockito.anyString(), Mockito.anyMap())).thenReturn(reader);
            List<String> row = repo.getSnapshotInfos("snap", TS, null, new SnapshotRetentionCache()).get(0);
            Assertions.assertEquals("OK", row.get(4));
            Assertions.assertEquals("db1", row.get(2));
            Assertions.assertTrue(row.get(3).contains("snap"));
            Assertions.assertEquals("42", row.get(5));
            Path other = Files.writeString(backupDir.resolve("other"), "keep");
            Assertions.assertEquals(row, repo.getSnapshotInfos("snap", TS, null, new SnapshotRetentionCache()).get(0));
            try (var files = Files.list(backupDir)) {
                Assertions.assertEquals(List.of(other), files.toList());
            }
            Assertions.assertEquals("keep", Files.readString(other));
        }
    }

    @Test
    public void testBackupDirectoryIsAFile(@TempDir Path tmp) throws Exception {
        Path file = Files.writeString(tmp.resolve("backup"), "keep");
        List<String> row = repository(file).getSnapshotInfos("snap", TS, null, new SnapshotRetentionCache()).get(0);
        Assertions.assertTrue(row.get(4).contains("Failed to create backup directory"));
        Assertions.assertTrue(row.get(4).contains(file.toString()));
        Assertions.assertEquals("keep", Files.readString(file));
    }
}
