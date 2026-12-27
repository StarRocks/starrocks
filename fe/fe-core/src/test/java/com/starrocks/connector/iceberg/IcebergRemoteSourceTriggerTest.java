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

package com.starrocks.connector.iceberg;

import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

public class IcebergRemoteSourceTriggerTest {
    @Test
    public void testClosingAnyQueueClosesTheSharedSourceOnce() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        RemoteFileInfoSource delegate = new RemoteFileInfoSource() {
            @Override
            public RemoteFileInfo getOutput() {
                throw new AssertionError("a closed source must not be read");
            }

            @Override
            public boolean hasMoreOutput() {
                return true;
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        IcebergRemoteSourceTrigger trigger = new IcebergRemoteSourceTrigger(delegate,
                IcebergMORParams.DATA_FILE_WITH_EQ_DELETE, false);
        QueueIcebergRemoteFileInfoSource first = new QueueIcebergRemoteFileInfoSource(trigger,
                trigger.getQueue(IcebergMORParams.DATA_FILE_WITH_EQ_DELETE));
        QueueIcebergRemoteFileInfoSource second = new QueueIcebergRemoteFileInfoSource(trigger,
                trigger.getQueue(IcebergMORParams.DATA_FILE_WITH_EQ_DELETE));

        first.close();
        assertEquals(1, closes.get());
        // a closed trigger reads nothing more
        assertFalse(second.hasMoreOutput());
        second.close();
        assertEquals(1, closes.get());
    }
}
