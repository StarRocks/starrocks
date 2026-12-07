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

package com.starrocks.http;

import com.starrocks.common.Config;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

/**
 * With enable_http_auth on, /api/health requires a login unless allow_anonymous_health_probe is set,
 * in which case a probe that sends no credentials (the kubelet's startup, liveness and readiness probes)
 * gets an answer, while /metrics keeps requiring a login.
 */
public class HealthProbeHttpAuthTest extends StarRocksHttpTestCase {

    private boolean savedEnableHttpAuth;
    private boolean savedAllowAnonymousHealthProbe;

    @BeforeEach
    public void enableHttpAuth() {
        savedEnableHttpAuth = Config.enable_http_auth;
        savedAllowAnonymousHealthProbe = Config.allow_anonymous_health_probe;
        Config.enable_http_auth = true;
    }

    @AfterEach
    public void restoreHttpAuth() {
        Config.enable_http_auth = savedEnableHttpAuth;
        Config.allow_anonymous_health_probe = savedAllowAnonymousHealthProbe;
    }

    private Response getWithoutCredentials(String path) throws IOException {
        Request request = new Request.Builder().get().url(BASE_URL + path).build();
        return networkClient.newCall(request).execute();
    }

    @Test
    public void testHealthRefusesRequestWithoutCredentialsByDefault() throws IOException {
        Config.allow_anonymous_health_probe = false;
        try (Response response = getWithoutCredentials("/api/health")) {
            String body = response.body().string();
            Assertions.assertEquals(401, response.code(), body);
        }
    }

    @Test
    public void testHealthAnswersProbeWithoutCredentialsWhenAllowed() throws IOException {
        Config.allow_anonymous_health_probe = true;
        try (Response response = getWithoutCredentials("/api/health")) {
            String body = response.body().string();
            Assertions.assertEquals(200, response.code(), body);
            Assertions.assertTrue(body.contains("online_backend_num"), body);
        }
    }

    @Test
    public void testMetricsStillRefusesRequestWithoutCredentialsWhenHealthAllowed() throws IOException {
        Config.allow_anonymous_health_probe = true;
        try (Response response = getWithoutCredentials("/metrics")) {
            String body = response.body().string();
            Assertions.assertEquals(401, response.code(), body);
        }
    }
}
