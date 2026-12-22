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


package com.starrocks.mysql.ssl;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.cert.X509Certificate;

public interface SSLChannel {
    boolean init() throws IOException;

    int readAll(ByteBuffer buffer) throws IOException;

    void write(ByteBuffer buffer) throws IOException;

    SSLDecoder createDecoder();

    /**
     * The certificate the client presented and the truststore verified during the handshake, or null if the client
     * presented none.
     */
    X509Certificate getPeerCertificate();
}
