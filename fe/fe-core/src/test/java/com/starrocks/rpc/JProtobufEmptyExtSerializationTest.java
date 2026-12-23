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

package com.starrocks.rpc;

import com.baidu.bjf.remoting.protobuf.Codec;
import com.baidu.bjf.remoting.protobuf.FieldType;
import com.baidu.bjf.remoting.protobuf.ProtobufProxy;
import com.baidu.bjf.remoting.protobuf.annotation.Protobuf;
import com.starrocks.proto.MetadataUpdateInfoExtPB;
import com.starrocks.proto.MetadataUpdateInfoPB;
import com.starrocks.proto.TabletDataSnapshotExtPB;
import com.starrocks.proto.TabletDataSnapshotPB;
import com.starrocks.proto.TabletMetadataExtPB;
import com.starrocks.proto.TabletMetadataPB;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class JProtobufEmptyExtSerializationTest {

    public static class PopulatedExtPB {
        @Protobuf(fieldType = FieldType.INT32, order = 1000, required = false)
        public Integer unknownInt;

        @Protobuf(fieldType = FieldType.STRING, order = 1001, required = false)
        public String unknownString;
    }

    public static class WriterTabletMetadataPB {
        @Protobuf(fieldType = FieldType.INT64, order = 1, required = false)
        public Long id;

        @Protobuf(fieldType = FieldType.INT64, order = 2, required = false)
        public Long version;

        @Protobuf(fieldType = FieldType.OBJECT, order = 25, required = false)
        public PopulatedExtPB ext;
    }

    public static class WriterMetadataUpdateInfoPB {
        @Protobuf(fieldType = FieldType.BOOL, order = 1, required = false)
        public Boolean enablePersistentIndex;

        @Protobuf(fieldType = FieldType.OBJECT, order = 8, required = false)
        public PopulatedExtPB ext;
    }

    public static class WriterTabletDataSnapshotPB {
        @Protobuf(fieldType = FieldType.INT64, order = 1, required = false)
        public Long tabletId;

        @Protobuf(fieldType = FieldType.OBJECT, order = 5, required = false)
        public PopulatedExtPB ext;
    }

    private static PopulatedExtPB newPopulatedExt() {
        PopulatedExtPB ext = new PopulatedExtPB();
        ext.unknownInt = 42;
        ext.unknownString = "future-ext";
        return ext;
    }

    @Test
    public void testDecodeTabletMetadataWithPopulatedExt() throws Exception {
        Assertions.assertNotNull(ProtobufProxy.create(TabletMetadataExtPB.class));

        WriterTabletMetadataPB writer = new WriterTabletMetadataPB();
        writer.id = 1001L;
        writer.version = 7L;
        writer.ext = newPopulatedExt();

        Codec<WriterTabletMetadataPB> writerCodec = ProtobufProxy.create(WriterTabletMetadataPB.class);
        Codec<TabletMetadataPB> readerCodec = ProtobufProxy.create(TabletMetadataPB.class);

        TabletMetadataPB decoded = readerCodec.decode(writerCodec.encode(writer));
        Assertions.assertEquals(1001L, decoded.id);
        Assertions.assertEquals(7L, decoded.version);
        Assertions.assertNotNull(decoded.ext);
        Assertions.assertNull(decoded.ext.jprotobufPad);

        TabletMetadataPB unset = new TabletMetadataPB();
        unset.id = 1002L;
        TabletMetadataPB decodedUnset = readerCodec.decode(readerCodec.encode(unset));
        Assertions.assertEquals(1002L, decodedUnset.id);
        Assertions.assertNull(decodedUnset.ext);
    }

    @Test
    public void testDecodeMetadataUpdateInfoWithPopulatedExt() throws Exception {
        Assertions.assertNotNull(ProtobufProxy.create(MetadataUpdateInfoExtPB.class));

        WriterMetadataUpdateInfoPB writer = new WriterMetadataUpdateInfoPB();
        writer.enablePersistentIndex = true;
        writer.ext = newPopulatedExt();

        Codec<WriterMetadataUpdateInfoPB> writerCodec = ProtobufProxy.create(WriterMetadataUpdateInfoPB.class);
        Codec<MetadataUpdateInfoPB> readerCodec = ProtobufProxy.create(MetadataUpdateInfoPB.class);

        MetadataUpdateInfoPB decoded = readerCodec.decode(writerCodec.encode(writer));
        Assertions.assertEquals(Boolean.TRUE, decoded.enablePersistentIndex);
        Assertions.assertNotNull(decoded.ext);
        Assertions.assertNull(decoded.ext.jprotobufPad);

        MetadataUpdateInfoPB unset = new MetadataUpdateInfoPB();
        unset.enablePersistentIndex = false;
        MetadataUpdateInfoPB decodedUnset = readerCodec.decode(readerCodec.encode(unset));
        Assertions.assertEquals(Boolean.FALSE, decodedUnset.enablePersistentIndex);
        Assertions.assertNull(decodedUnset.ext);
    }

    @Test
    public void testDecodeTabletDataSnapshotWithPopulatedExt() throws Exception {
        Assertions.assertNotNull(ProtobufProxy.create(TabletDataSnapshotExtPB.class));

        WriterTabletDataSnapshotPB writer = new WriterTabletDataSnapshotPB();
        writer.tabletId = 2001L;
        writer.ext = newPopulatedExt();

        Codec<WriterTabletDataSnapshotPB> writerCodec = ProtobufProxy.create(WriterTabletDataSnapshotPB.class);
        Codec<TabletDataSnapshotPB> readerCodec = ProtobufProxy.create(TabletDataSnapshotPB.class);

        TabletDataSnapshotPB decoded = readerCodec.decode(writerCodec.encode(writer));
        Assertions.assertEquals(2001L, decoded.tabletId);
        Assertions.assertNotNull(decoded.ext);
        Assertions.assertNull(decoded.ext.jprotobufPad);

        TabletDataSnapshotPB unset = new TabletDataSnapshotPB();
        unset.tabletId = 2002L;
        TabletDataSnapshotPB decodedUnset = readerCodec.decode(readerCodec.encode(unset));
        Assertions.assertEquals(2002L, decodedUnset.tabletId);
        Assertions.assertNull(decodedUnset.ext);
    }
}
