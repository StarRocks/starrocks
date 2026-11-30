// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.persist.image.coverage;

import com.starrocks.catalog.CatalogIdGenerator;
import com.starrocks.common.Pair;
import com.starrocks.common.io.Text;
import com.starrocks.persist.ImageHeader;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionReader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.image.coverage.BytecodeFieldCoverageTest.Manager;
import com.starrocks.persist.image.coverage.BytecodeFieldCoverageTest.UnconvertedPayload;
import com.starrocks.persist.image.coverage.ClassFiles.Method;
import com.starrocks.persist.image.coverage.CoverageVerifier.Code;
import com.starrocks.persist.image.coverage.CoverageVerifier.Scope;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.proto.SmallFilePB;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.objectweb.asm.Type;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "starrocks.imageCoverage.enabled", matches = "true")
public class ImageDispatchTest {
    private record RegistryModule(Saver saver, List<Pair<SectionId, SectionLoader>> loaders) {
        @FunctionalInterface
        interface Saver {
            void save(ImageWriterV3 writer) throws IOException;
        }
    }

    static class Holder {
        private final Manager manager = new Manager();

        Manager getManager() {
            return manager;
        }
    }

    static class Registry {
        private final Holder holder = new Holder();
        private final Manager extra = new Manager();

        void writeImage(ImageWriter writer) throws IOException, SRMetaBlockException {
            ImageWriter output = writer;
            holder.getManager().saveV2(output);
            writeExtra(output);
        }

        private void writeExtra(ImageWriter writer) throws IOException, SRMetaBlockException {
            writeManager(extra, writer);
        }

        private static void writeManager(Manager manager, ImageWriter writer) throws IOException, SRMetaBlockException {
            manager.saveV2(writer);
        }

        List<RegistryModule> modules() {
            Manager registered = holder.getManager();
            // Constructing a registration is insufficient if it never reaches the registry.
            new RegistryModule(extra::saveV3, extra.loaders());
            return List.of(new RegistryModule(registered::saveV3, registered.loaders()));
        }
    }

    static class ConfiguredRegistry {
        private final Manager manager;

        ConfiguredRegistry(boolean variant) {
            manager = variant ? new UnconvertedPayload() : new Manager();
        }

        void writeImage(ImageWriter writer) throws IOException, SRMetaBlockException {
            manager.saveV2(writer);
        }

        List<RegistryModule> modules() {
            return List.of(new RegistryModule(manager::saveV3, manager.loaders()));
        }
    }

    static class HeaderRegistry {
        private final CatalogIdGenerator sequence = new CatalogIdGenerator(0);

        void writeImage(ImageWriter writer) throws IOException {
            writeHeader(writer.getDataOutputStream());
        }

        private void writeHeader(DataOutputStream stream) throws IOException {
            stream.writeInt(2);
            ImageHeader header = new ImageHeader();
            header.setBatchEndId(sequence.getBatchEndId());
            Text.writeString(stream, GsonUtils.GSON.toJson(header));
        }

        private void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.GTID_GENERATOR)) {
                section.writeManager(SmallFilePB.newBuilder().setSize(sequence.getBatchEndId()).build());
            }
        }

        private void loadV3(SectionReader reader) throws IOException {
            sequence.setId(reader.readManager(SmallFilePB.parser()).getSize());
        }

        List<RegistryModule> modules() {
            return List.of(new RegistryModule(this::saveV3, List.of(Pair.create(SectionId.GTID_GENERATOR, this::loadV3))));
        }

        List<RegistryModule> modulesWithWrongSection() {
            return List.of(new RegistryModule(this::saveV3, List.of(Pair.create(SectionId.NODE_MGR, this::loadV3))));
        }
    }

    static class EscapedWriter {
        private ImageWriter writer;

        void writeImage(ImageWriter output) {
            writer = output;
        }

        List<RegistryModule> modules() {
            return List.of();
        }
    }

    @Test
    public void discoversHelperCallsAndRequiresRegistrationForTheActualReceiver() {
        ClassFiles classes = new ClassFiles();
        var discovery = discover(classes, Registry.class);
        assertEquals(2, discovery.v2Entries());
        assertEquals(2, discovery.scopes().size());
        assertEquals(List.of(Code.MISSING_CODEC), discovery.issues().stream().map(CoverageVerifier.Issue::code).toList());
        Scope registered = discovery.scopes().get(0);
        assertTrue(registered.name().contains("#holder.manager"));
        assertTrue(BytecodeFieldCoverageTest.verifier(classes).check(registered).passed());
        Scope extra = discovery.scopes().get(1);
        assertTrue(extra.name().contains("#extra"));
        assertNull(extra.v3());
        var report = BytecodeFieldCoverageTest.verifier(classes).check(extra);
        assertEquals(1, report.obligations());
        assertFalse(report.passed());
    }

    @Test
    public void checksNewFieldsOnEveryConcreteImplementation() {
        ClassFiles classes = new ClassFiles();
        var discovery = discover(classes, ConfiguredRegistry.class);
        assertEquals(1, discovery.v2Entries());
        assertEquals(2, discovery.scopes().size());
        assertTrue(discovery.issues().isEmpty(), discovery.issues().toString());
        CoverageVerifier verifier = BytecodeFieldCoverageTest.verifier(classes);
        var reports = discovery.scopes().stream().map(scope -> verifier.check(scope)).toList();
        assertEquals(1, reports.stream().filter(CoverageVerifier.Report::passed).count());
        var report = reports.stream().filter(r -> r.implementation().equals(UnconvertedPayload.class.getName()))
                .findFirst().orElseThrow();
        assertTrue(report.issues().stream().anyMatch(issue -> issue.code() == Code.MISSING_ENCODE
                && issue.field().endsWith("#newEpoch:J")), report.issues().toString());
    }

    @Test
    public void followsRawHeaderWriteAndInlineLoader() {
        ClassFiles classes = new ClassFiles();
        var discovery = discover(classes, HeaderRegistry.class);
        assertEquals(1, discovery.v2Entries());
        assertTrue(discovery.issues().isEmpty(), discovery.issues().toString());
        var report = BytecodeFieldCoverageTest.verifier(classes).check(discovery.scopes().get(0));
        assertTrue(report.passed(), report.issues().toString());
        assertEquals(1, report.obligations());
        assertEquals(List.of(ImageHeader.class.getName()), report.v2PayloadTypes());
        assertEquals(ImageHeader.class.getName() + "#batchEndId:J", report.covered().get(0).field());
    }

    @Test
    public void rejectsInlineLoaderRegisteredUnderTheWrongSection() {
        ClassFiles classes = new ClassFiles();
        var discovery = discover(classes, HeaderRegistry.class, "modulesWithWrongSection");
        assertTrue(discovery.issues().isEmpty(), discovery.issues().toString());
        var report = BytecodeFieldCoverageTest.verifier(classes).check(discovery.scopes().get(0));
        assertTrue(report.issues().stream().anyMatch(issue -> issue.code() == Code.MISSING_CODEC
                && issue.detail().contains("GTID_GENERATOR")), report.issues().toString());
    }

    @Test
    public void doesNotSilentlySkipUntraceableWriter() {
        var discovery = discover(new ClassFiles(), EscapedWriter.class);
        assertTrue(discovery.issues().stream().anyMatch(issue -> issue.code() == Code.UNKNOWN_IMAGE_DISPATCH
                && issue.detail().contains("escapes dispatch")), discovery.issues().toString());
    }

    private static ImageDispatch.Discovery discover(ClassFiles classes, Class<?> owner) {
        return discover(classes, owner, "modules");
    }

    private static ImageDispatch.Discovery discover(ClassFiles classes, Class<?> owner, String registry) {
        String type = Type.getInternalName(owner);
        return new ImageDispatch(classes).discover(new Method(type, "writeImage",
                '(' + ImageDispatch.V2_WRITER.getDescriptor() + ")V"),
                new Method(type, registry, "()Ljava/util/List;"));
    }
}
