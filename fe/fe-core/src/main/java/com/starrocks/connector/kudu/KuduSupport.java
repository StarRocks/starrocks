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

package com.starrocks.connector.kudu;

import com.starrocks.connector.exception.StarRocksConnectorException;

public final class KuduSupport {
    public static final String UNAVAILABLE_MESSAGE =
            "Kudu is not included in this build; rebuild with --with-connector-kudu";
    private static final boolean AVAILABLE = clientPresent();

    private KuduSupport() {
    }

    private static boolean clientPresent() {
        try {
            Class.forName("org.apache.kudu.client.KuduClient", false, KuduSupport.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    public static boolean isAvailable() {
        return AVAILABLE;
    }

    public static void checkAvailable() {
        if (!AVAILABLE) {
            throw new StarRocksConnectorException(UNAVAILABLE_MESSAGE);
        }
    }
}
