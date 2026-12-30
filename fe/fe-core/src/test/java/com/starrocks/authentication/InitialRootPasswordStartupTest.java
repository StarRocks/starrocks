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

package com.starrocks.authentication;

import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A new FE that becomes the leader with {@code initial_root_password_mode = generate}.
 */
public class InitialRootPasswordStartupTest {
    @BeforeAll
    public static void beforeAll() {
        Config.initial_root_password_mode = "generate";
        UtFrameUtils.createMinStarRocksCluster();
    }

    @AfterAll
    public static void afterAll() {
        Config.initial_root_password_mode = "empty";
    }

    private static UserIdentity login(String password) throws AuthenticationException {
        return AuthenticationHandler.authenticate(new ConnectContext(),
                AuthCredentials.ofPassword(AuthenticationMgr.ROOT_USER, password, AuthChannel.HTTP, "127.0.0.1"));
    }

    @Test
    public void testRootNeedsGeneratedPassword() throws Exception {
        Assertions.assertThrows(AuthenticationException.class, () -> login(""));
        String password = Files.readString(Path.of(Config.meta_dir, "initial_root_password")).strip();
        Assertions.assertEquals(UserIdentity.ROOT, login(password));
    }
}
