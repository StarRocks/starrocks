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

package com.starrocks.persist.image;

import com.google.gson.JsonObject;
import com.google.gson.annotations.SerializedName;
import com.google.protobuf.Message;
import com.google.protobuf.UnknownFieldSet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.common.Pair;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.persist.proto.IndexEntryPB;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.parser.AstBuilder;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.starrocks.common.jmockit.Deencapsulation.getField;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Shared file and global-state fixtures for manager image tests. */
final class LoadImageTestSupport {

    private LoadImageTestSupport() {
    }

    @FunctionalInterface
    interface SaveImage {
        void save(ImageWriterV3 writer) throws IOException;
    }

    @FunctionalInterface
    interface SaveV2 {
        void save(ImageWriter writer) throws Exception;
    }

    @FunctionalInterface
    interface LoadV2 {
        void load(SRMetaBlockReader reader) throws Exception;
    }

    static void v2(SaveV2 save, LoadV2 load) throws Exception {
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        save.save(image.getImageWriter());
        SRMetaBlockReaderV2 reader = new SRMetaBlockReaderV2(image.getJsonReader());
        load.load(reader);
        reader.close();
    }

    static Path save(Path dir, SaveImage save) throws Exception {
        Path file = Files.createTempFile(dir, "load-image-", ".v3");
        try (OutputStream output = Files.newOutputStream(file);
                ImageWriterV3 writer = new ImageWriterV3(output, 123)) {
            save.save(writer);
            writer.finish();
        }
        return file;
    }

    static Path entries(Path dir, SectionId id, Message manager, List<? extends Message> entries) throws Exception {
        return save(dir, writer -> {
            try (SectionWriter section = writer.beginSection(id)) {
                section.writeManager(manager);
                for (Message entry : entries) {
                    section.writeEntry(entry);
                }
            }
        });
    }

    static Path entries(Path dir, SectionId id, List<? extends Message> entries) throws Exception {
        return save(dir, writer -> {
            try (SectionWriter section = writer.beginSection(id)) {
                for (Message entry : entries) {
                    section.writeEntry(entry);
                }
            }
        });
    }

    static List<IndexEntryPB> load(Path file, List<Pair<SectionId, SectionLoader>> loaders) throws Exception {
        try (ImageReaderV3 reader = new ImageReaderV3(file)) {
            reader.load(loaders);
            return reader.sections();
        }
    }

    static GlobalStateMgr global() {
        return global(true);
    }

    static GlobalStateMgr globalWithVariables() {
        GlobalStateMgr global = global();
        Mockito.when(global.getVariableMgr()).thenReturn(new VariableMgr());
        return global;
    }

    static GlobalStateMgr global(boolean checkpoint) {
        GlobalStateMgr global = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(global.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
        Mockito.when(global.getTabletInvertedIndex()).thenReturn(new TabletInvertedIndex());
        Mockito.when(global.getSqlParser()).thenReturn(new SqlParser(AstBuilder.getInstance()));
        transactions(global);
        // Daemons left by earlier tests in the same JVM also call getCurrentState(). Mockito records the last
        // call on a mock regardless of thread, so a daemon calling the mock between when() and thenReturn() of a
        // test's stubbing makes the stub land on the daemon's method. Only the test thread sees the mock.
        Thread owner = Thread.currentThread();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState(Invocation invocation) {
                return Thread.currentThread() == owner ? global : invocation.proceed();
            }

            @Mock
            public boolean isCheckpointThread(Invocation invocation) {
                return Thread.currentThread() == owner ? checkpoint : invocation.proceed();
            }
        };
        return global;
    }

    static GlobalTransactionMgr transactions(GlobalStateMgr global) {
        GlobalTransactionMgr transactions = new GlobalTransactionMgr(global);
        Mockito.when(global.getGlobalTransactionMgr()).thenReturn(transactions);
        return transactions;
    }

    static void assertAllPersistedFieldsPresent(Object value) {
        JsonObject json = GsonUtils.GSON.toJsonTree(value).getAsJsonObject();
        for (Class<?> type = value.getClass(); type != null; type = type.getSuperclass()) {
            for (Field field : type.getDeclaredFields()) {
                SerializedName annotation = field.getAnnotation(SerializedName.class);
                if (annotation != null) {
                    assertTrue(json.has(annotation.value()),
                            "fixture does not exercise " + type.getName() + "." + field.getName());
                }
            }
        }
    }

    static <T> T gson(T value, Class<T> type) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(value, type), type);
    }

    static <K, V> void assertMap(Map<K, V> expected, Map<K, V> actual) {
        assertEquals(expected.keySet(), actual.keySet());
        expected.forEach((key, value) -> GsonEquivalence.assertEquivalent(value, actual.get(key)));
    }

    static void assertMaps(Object expected, Object actual, String... fields) {
        for (String field : fields) {
            assertMap(getField(expected, field), getField(actual, field));
        }
    }

    static UnknownFieldSet unknownFields() {
        return UnknownFieldSet.newBuilder().addField(1000,
                UnknownFieldSet.Field.newBuilder().addVarint(91).build()).build();
    }
}
