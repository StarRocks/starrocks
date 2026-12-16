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

package com.starrocks.server;

import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.fs.HdfsUtil;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public final class StorageVolumeAccessChecker {
    static final String TEMP_FILE_PREFIX = ".starrocks_sv_access_check_";

    private StorageVolumeAccessChecker() {
    }

    public static void check(String svName, String svType, List<String> locations, Map<String, String> params)
            throws DdlException {
        for (String location : locations) {
            // Write an empty temp file and then delete it to verify that the credentials have
            // actual write and delete access to the location. checkPathExist() only verifies path existence,
            // not write permission, and will silently succeed when the path does not yet exist.
            //
            // Note: For HDFS and object storage (S3/GCS/Azure), writeFile will create intermediate
            // directories automatically if they do not exist. This means a non-existent path with
            // valid credentials will pass the check, which is the desired behavior — the path will
            // be created on demand when data is actually written.
            String normalizedLoc = location.endsWith("/") ? location : location + "/";
            String tempPath = normalizedLoc + TEMP_FILE_PREFIX + UUID.randomUUID();
            try {
                HdfsUtil.writeFile(new byte[0], tempPath, new HashMap<>(params));
            } catch (StarRocksException e) {
                throw accessCheckFailure(svName, svType, location, rootCauseMessage(e));
            }
            // Loads, queries and compaction do not delete objects, but vacuum, DROP TABLE / PARTITION and shard
            // cleanup do. A credential that cannot delete would pass every load and query while garbage and the
            // data of dropped tables pile up in the location forever, so a failed delete fails the check.
            try {
                HdfsUtil.deletePath(tempPath, new HashMap<>(params));
                // deletePath() drops the boolean of FileSystem.delete(), so confirm the file is gone.
                if (HdfsUtil.checkPathExist(tempPath, new HashMap<>(params))) {
                    throw new StarRocksException("the file still exists after the delete");
                }
            } catch (StarRocksException e) {
                throw accessCheckFailure(svName, svType, location, String.format(
                        "cannot delete objects, temp file '%s' is left behind: %s. Without delete permission, " +
                                "compaction garbage and the data of dropped tables and partitions are never reclaimed",
                        tempPath, rootCauseMessage(e)));
            }
        }
    }

    private static String rootCauseMessage(Throwable e) {
        Throwable cause = Throwables.getRootCause(e);
        String message = cause.getMessage();
        return Strings.isNullOrEmpty(message) ? cause.toString() : message;
    }

    private static DdlException accessCheckFailure(String svName, String svType, String location, String error) {
        return new DdlException(String.format(
                "Storage volume accessibility check failed. storage volume: '%s', type: '%s', location: '%s', error: %s",
                svName, svType, location, error));
    }
}
