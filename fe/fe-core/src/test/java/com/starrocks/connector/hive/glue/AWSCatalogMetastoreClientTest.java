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

package com.starrocks.connector.hive.glue;

import com.starrocks.connector.hive.glue.metastore.AWSGlueClientFactory;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.hive.conf.HiveConf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.AccessDeniedException;
import software.amazon.awssdk.services.glue.model.CreateDatabaseRequest;
import software.amazon.awssdk.services.glue.model.GetDatabaseRequest;

public class AWSCatalogMetastoreClientTest {

    private static GlueClient mockGlueClient(RuntimeException getDefaultDatabaseFailure) {
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient.getDatabase(Mockito.any(GetDatabaseRequest.class))).thenThrow(getDefaultDatabaseFailure);
        new MockUp<AWSGlueClientFactory>() {
            @Mock
            public GlueClient newClient() {
                return glueClient;
            }
        };
        return glueClient;
    }

    @Test
    public void testNoPermissionOnDefaultDatabaseDoesNotFailClient() {
        GlueClient glueClient = mockGlueClient(AccessDeniedException.builder()
                .message("Insufficient Lake Formation permission(s): Required Describe on default").build());

        Assertions.assertDoesNotThrow(() -> new AWSCatalogMetastoreClient(new HiveConf(), null, false));
        Mockito.verify(glueClient, Mockito.never()).createDatabase(Mockito.any(CreateDatabaseRequest.class));
    }

    @Test
    public void testOtherDefaultDatabaseCheckFailureDoesNotFailClient() {
        GlueClient glueClient = mockGlueClient(SdkClientException.create("Unable to execute HTTP request"));

        Assertions.assertDoesNotThrow(() -> new AWSCatalogMetastoreClient(new HiveConf(), null, false));
        Mockito.verify(glueClient, Mockito.never()).createDatabase(Mockito.any(CreateDatabaseRequest.class));
    }
}
