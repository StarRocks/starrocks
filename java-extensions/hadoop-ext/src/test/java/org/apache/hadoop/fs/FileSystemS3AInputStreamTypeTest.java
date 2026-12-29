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

package org.apache.hadoop.fs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.s3a.Constants;
import org.apache.hadoop.fs.s3a.impl.streams.InputStreamType;
import org.apache.hadoop.fs.s3a.impl.streams.StreamIntegration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicInteger;

public class FileSystemS3AInputStreamTypeTest {
    private static final String SCHEME = "streamtypetest";
    private static final AtomicInteger BUCKET_ID = new AtomicInteger();

    private static Configuration newConf() {
        Configuration conf = new Configuration(false);
        conf.set("fs." + SCHEME + ".impl", RawLocalFileSystem.class.getName());
        return conf;
    }

    private static InputStreamType streamTypeSeenByFileSystem(Configuration conf) throws IOException {
        URI uri = URI.create(SCHEME + "://bucket-" + BUCKET_ID.incrementAndGet() + "/");
        try (FileSystem fs = FileSystem.get(uri, conf)) {
            return StreamIntegration.determineInputStreamType(fs.getConf());
        }
    }

    @Test
    public void testUnsetStreamTypeDefaultsToClassic() throws IOException {
        Assertions.assertEquals(InputStreamType.Analytics, StreamIntegration.determineInputStreamType(newConf()));
        Assertions.assertEquals(InputStreamType.Classic, streamTypeSeenByFileSystem(newConf()));
    }

    @Test
    public void testExplicitStreamTypeIsKept() throws IOException {
        Configuration conf = newConf();
        conf.set(Constants.INPUT_STREAM_TYPE, Constants.INPUT_STREAM_TYPE_ANALYTICS);
        Assertions.assertEquals(InputStreamType.Analytics, streamTypeSeenByFileSystem(conf));

        conf = newConf();
        conf.set(Constants.INPUT_STREAM_TYPE, Constants.INPUT_STREAM_TYPE_PREFETCH);
        Assertions.assertEquals(InputStreamType.Prefetch, streamTypeSeenByFileSystem(conf));
    }

    @Test
    public void testStreamTypeFromConfigResourceIsKept(@TempDir java.nio.file.Path dir) throws IOException {
        java.nio.file.Path coreSite = dir.resolve("core-site.xml");
        Files.writeString(coreSite, "<configuration><property><name>" + Constants.INPUT_STREAM_TYPE +
                "</name><value>" + Constants.INPUT_STREAM_TYPE_ANALYTICS + "</value></property></configuration>",
                StandardCharsets.UTF_8);
        Configuration conf = newConf();
        conf.addResource(new Path(coreSite.toUri()));
        Assertions.assertEquals(InputStreamType.Analytics, streamTypeSeenByFileSystem(conf));
    }

    @Test
    public void testLegacyPrefetchFlagIsKept() throws IOException {
        Configuration conf = newConf();
        conf.setBoolean(Constants.PREFETCH_ENABLED_KEY, true);
        Assertions.assertEquals(InputStreamType.Prefetch, streamTypeSeenByFileSystem(conf));
    }
}
