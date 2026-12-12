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

package com.starrocks.connector.delta;

import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeltaLakeWriteSupportTest {
    private static final String TABLE = "s3://bucket/warehouse/t";

    private static void check(Configuration conf, String location, String allowed) {
        DeltaLakeWriteSupport.checkS3Location(conf, location, allowed);
    }

    private static String refusal(Configuration conf, String location, String allowed) {
        return assertThrows(StarRocksConnectorException.class, () -> check(conf, location, allowed)).getMessage();
    }

    @Test
    public void testS3SchemesAreAccepted() {
        for (String scheme : new String[] {"s3", "s3a", "s3n", "S3A"}) {
            assertDoesNotThrow(() -> check(new Configuration(false), scheme + "://bucket/path/t", ""));
        }
    }

    @Test
    public void testOtherSchemesAreRefused() {
        for (String location : new String[] {"hdfs://nn:8020/t", "gs://bucket/t", "abfss://c@a.dfs.core.windows.net/t",
                "oss://bucket/t", "file:///tmp/t", "/tmp/t", ""}) {
            assertTrue(refusal(new Configuration(false), location, "").contains("only tables on AWS S3"), location);
        }
    }

    @Test
    public void testExpressDirectoryBucketIsRefused() {
        assertTrue(refusal(new Configuration(false), "s3://bucket--use1-az4--x-s3/t", "")
                .contains("S3 Express"));
    }

    @Test
    public void testAwsEndpointsAreAccepted() {
        for (String endpoint : new String[] {"s3.amazonaws.com", "s3.us-east-1.amazonaws.com",
                "https://s3.eu-west-2.amazonaws.com", "s3-fips.us-gov-west-1.amazonaws.com",
                "s3.dualstack.ap-southeast-2.amazonaws.com", "s3-fips.dualstack.us-east-2.amazonaws.com",
                "s3.cn-north-1.amazonaws.com.cn", "S3.US-WEST-2.AMAZONAWS.COM/"}) {
            Configuration conf = new Configuration(false);
            conf.set(DeltaLakeWriteSupport.ENDPOINT_KEY, endpoint);
            assertDoesNotThrow(() -> check(conf, TABLE, ""), endpoint);
        }
    }

    @Test
    public void testOtherEndpointsAreRefusedUnlessListed() {
        for (String endpoint : new String[] {"minio.local:9000", "http://10.0.0.5:9000", "s3.example.com",
                "s3express-use1-az4.us-east-1.amazonaws.com", "bucket.vpce-0a1.s3.us-east-1.vpce.amazonaws.com",
                "evil-s3.amazonaws.com.example.com"}) {
            Configuration conf = new Configuration(false);
            conf.set(DeltaLakeWriteSupport.ENDPOINT_KEY, endpoint);
            String message = refusal(conf, TABLE, "");
            assertTrue(message.contains("delta_lake_write_allowed_s3_endpoints"), endpoint);
        }
    }

    @Test
    public void testAllowListAcceptsHostWithOrWithoutPortAndScheme() {
        Configuration conf = new Configuration(false);
        conf.set(DeltaLakeWriteSupport.ENDPOINT_KEY, "http://MinIO.local:9000");
        assertDoesNotThrow(() -> check(conf, TABLE, "minio.local:9000"));
        assertDoesNotThrow(() -> check(conf, TABLE, "other:1, https://minio.local:9000/"));
        assertDoesNotThrow(() -> check(conf, TABLE, "minio.local"));
        assertTrue(refusal(conf, TABLE, "minio.local:9001, elsewhere").contains("not AWS S3"));
        assertTrue(refusal(conf, TABLE, null).contains("not AWS S3"));
    }

    @Test
    public void testBucketEndpointOverridesTheGlobalOne() {
        Configuration conf = new Configuration(false);
        conf.set(DeltaLakeWriteSupport.ENDPOINT_KEY, "s3.us-east-1.amazonaws.com");
        conf.set("fs.s3a.bucket.bucket.endpoint", "minio.local:9000");
        assertTrue(refusal(conf, TABLE, "").contains("minio.local:9000"));
        assertDoesNotThrow(() -> check(conf, "s3://other/t", ""));
    }

    @Test
    public void testConditionalCreateTurnedOffIsRefused() {
        Configuration global = new Configuration(false);
        global.setBoolean(DeltaLakeWriteSupport.CONDITIONAL_CREATE_KEY, false);
        assertTrue(refusal(global, TABLE, "").contains("conditional create"));

        Configuration perBucket = new Configuration(false);
        perBucket.setBoolean("fs.s3a.bucket.bucket.create.conditional.enabled", false);
        assertTrue(refusal(perBucket, TABLE, "").contains("conditional create"));
        assertDoesNotThrow(() -> check(perBucket, "s3://other/t", ""));
    }

    @Test
    public void testEndpointParsing() {
        assertEquals(List.of("a:1", "b"), DeltaLakeWriteSupport.parseEndpoints(" http://A:1/ , ,B"));
        assertEquals(List.of(), DeltaLakeWriteSupport.parseEndpoints(""));
        assertEquals(List.of(), DeltaLakeWriteSupport.parseEndpoints(null));
        assertTrue(DeltaLakeWriteSupport.isAwsEndpoint("s3.amazonaws.com"));
        assertFalse(DeltaLakeWriteSupport.isAwsEndpoint("amazonaws.com"));
    }

    @Test
    public void testS3LogStoreIsSelectedExplicitlyForTheS3Schemes() {
        Configuration conf = new Configuration(false);
        DeltaLakeWriteSupport.selectS3LogStore(conf);
        for (String scheme : new String[] {"s3", "s3a", "s3n"}) {
            assertEquals("io.delta.storage.S3LogStore", conf.get("io.delta.kernel.logStore." + scheme + ".impl"));
        }
        assertNull(conf.get("io.delta.kernel.logStore.hdfs.impl"));
    }
}
