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

import com.google.gson.annotations.SerializedName;
import com.starrocks.common.Pair;
import com.starrocks.common.Range;
import com.starrocks.meta.SqlDigestBlackList;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.gson.RuntimeTypeAdapterFactory;
import com.starrocks.persist.gson.internal.RuntimeTypeAdapterTypes;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionReader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.image.coverage.CoverageVerifier.Code;
import com.starrocks.persist.image.coverage.CoverageVerifier.Report;
import com.starrocks.persist.image.coverage.CoverageVerifier.Scope;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.proto.Int64ListPB;
import com.starrocks.persist.proto.KafkaPartitionOffsetsPB;
import com.starrocks.persist.proto.SmallFilePB;
import com.starrocks.system.HistoricalNodeMgr;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "starrocks.imageCoverage.enabled", matches = "true")
public class BytecodeFieldCoverageTest {
    static class Base {
        @SerializedName("e")
        long epoch = 17;

        long epoch() {
            return epoch;
        }

        long adjustedEpoch() {
            return epoch + 1;
        }

        void advance(long incoming) {
            if (incoming > epoch) {
                epoch = incoming;
            }
        }
    }

    static class Payload extends Base {
        @SerializedName("transient")
        transient int transientState;

        Payload() {
        }

        Payload(long incoming) {
            advance(incoming);
        }
    }

    static class JsonOnlySubtype extends Payload {
        JsonOnlySubtype() {
        }

        JsonOnlySubtype(long incoming) {
            super(incoming);
        }
    }

    static class NewPayload {
        @SerializedName("new_epoch")
        long newEpoch = 21;
    }

    static class Manager {
        final Set<Payload> payloads = new HashSet<>();
        final List<Payload> restored = new ArrayList<>();

        void saveV2(ImageWriter writer) throws IOException, SRMetaBlockException {
            var block = writer.getBlockWriter(SRMetaBlockID.SMALL_FILE_MGR, 1 + payloads.size());
            List<Payload> snapshot = payloads.stream().filter(payload -> payload.epoch() >= 0).toList();
            for (Payload payload : snapshot) {
                block.writeJson(payload);
            }
            block.close();
        }

        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                for (Payload payload : payloads) {
                    section.writeEntry(SmallFilePB.newBuilder().setSize(payload.epoch).build());
                }
            }
        }

        List<Pair<SectionId, SectionLoader>> loaders() {
            return List.of(Pair.create(SectionId.SMALL_FILE_MGR, this::load));
        }

        void load(SectionReader reader) throws IOException {
            reader.readEntries(SmallFilePB.parser(), pb -> restored.add(new Payload(pb.getSize())));
        }
    }

    static class UnconvertedPayload extends Manager {
        NewPayload extra;

        @Override
        void saveV2(ImageWriter writer) throws IOException, SRMetaBlockException {
            super.saveV2(writer);
            var block = writer.getBlockWriter(SRMetaBlockID.SMALL_FILE_MGR, 1);
            block.writeJson(extra);
            block.close();
        }
    }

    static class MissingWrite extends Manager {
        @Override
        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                section.writeEntry(SmallFilePB.getDefaultInstance());
            }
        }
    }

    static class DiscardedBuilder extends Manager {
        @Override
        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                for (Payload payload : payloads) {
                    SmallFilePB.newBuilder().setSize(payload.epoch);
                    section.writeEntry(SmallFilePB.getDefaultInstance());
                }
            }
        }
    }

    static class MissingRead extends Manager {
        @Override
        List<Pair<SectionId, SectionLoader>> loaders() {
            return List.of(Pair.create(SectionId.SMALL_FILE_MGR, reader -> {
                Function<SmallFilePB, Payload> unused = pb -> new Payload(pb.getSize());
                assert unused != null;
                reader.readEntries(SmallFilePB.parser(), pb -> restored.add(new Payload(18)));
            }));
        }
    }

    static class GetterSave extends Manager {
        @Override
        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                for (Payload payload : payloads) {
                    section.writeEntry(SmallFilePB.newBuilder().setSize(payload.epoch()).build());
                }
            }
        }
    }

    static class GetterMissingRead extends GetterSave {
        @Override
        List<Pair<SectionId, SectionLoader>> loaders() {
            return List.of(Pair.create(SectionId.SMALL_FILE_MGR, reader ->
                    reader.readEntries(SmallFilePB.parser(), pb -> restored.add(new Payload(18)))));
        }
    }

    static class UnverifiedGetter extends MissingRead {
        @Override
        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                for (Payload payload : payloads) {
                    section.writeEntry(SmallFilePB.newBuilder().setSize(payload.adjustedEpoch()).build());
                }
            }
        }
    }

    static class DiscardedLoader extends Manager {
        @Override
        List<Pair<SectionId, SectionLoader>> loaders() {
            Pair<SectionId, SectionLoader> discarded = Pair.create(SectionId.SMALL_FILE_MGR, this::load);
            assert discarded.second != null;
            return List.of();
        }
    }

    static class WrongSection extends Manager {
        @Override
        List<Pair<SectionId, SectionLoader>> loaders() {
            return List.of(Pair.create(SectionId.NODE_MGR, this::load));
        }
    }

    static class MismatchedParser extends Manager {
        @Override
        void load(SectionReader reader) throws IOException {
            reader.readEntries(Int64ListPB.parser(), pb -> restored.add(new Payload(pb.getValues(0))));
        }
    }

    static class ChildOnly extends Manager {
        @Override
        void load(SectionReader reader) throws IOException {
            reader.readEntries(SmallFilePB.parser(), pb -> restored.add(decode(pb)));
        }

        private static Payload decode(SmallFilePB pb) {
            new Payload();
            return new JsonOnlySubtype(pb.getSize());
        }
    }

    static class VariantRecovery extends Manager {
        @Override
        void load(SectionReader reader) throws IOException {
            reader.readEntries(SmallFilePB.parser(), pb -> restored.add(decode(pb)));
        }

        private Payload decode(SmallFilePB pb) {
            if (pb.hasName()) {
                return decodeChild(pb);
            }
            Payload value = new Payload();
            value.advance(pb.getSize());
            return value;
        }

        JsonOnlySubtype decodeChild(SmallFilePB pb) {
            JsonOnlySubtype value = new JsonOnlySubtype();
            value.advance(pb.getSize());
            return value;
        }
    }

    static class ChildMissingRead extends VariantRecovery {
        @Override
        JsonOnlySubtype decodeChild(SmallFilePB pb) {
            return new JsonOnlySubtype();
        }
    }

    static class StaticHelperRecovery extends VariantRecovery {
        @Override
        void load(SectionReader reader) throws IOException {
            reader.readEntries(SmallFilePB.parser(), pb -> restored.add(decodeWithHelper(pb)));
        }

        private Payload decodeWithHelper(SmallFilePB pb) {
            if (pb.hasName()) {
                return new JsonOnlySubtype();
            }
            Payload value = new Payload();
            fillCore(value, pb);
            return value;
        }

        private static void fillCore(Payload value, SmallFilePB pb) {
            value.advance(pb.getSize());
        }
    }

    static class InstanceFactoryRecovery extends VariantRecovery {
        @Override
        void load(SectionReader reader) throws IOException {
            reader.readEntries(SmallFilePB.parser(), pb -> restored.add(decodeWithFactory(pb)));
        }

        private Payload decodeWithFactory(SmallFilePB pb) {
            Payload value = allocate(pb.hasName());
            value.advance(pb.getSize());
            return value;
        }

        Payload allocate(boolean child) {
            return child ? new JsonOnlySubtype() : new Payload();
        }
    }

    static class VariantSave extends VariantRecovery {
        @Override
        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                section.writeEntry(encode(new Payload()));
                section.writeEntry(encodeChild(new JsonOnlySubtype()));
            }
        }

        private static SmallFilePB encode(Payload value) {
            return SmallFilePB.newBuilder().setSize(value.epoch).build();
        }

        SmallFilePB encodeChild(JsonOnlySubtype value) {
            return encode(value);
        }
    }

    static class ChildMissingWrite extends VariantSave {
        @Override
        SmallFilePB encodeChild(JsonOnlySubtype value) {
            return SmallFilePB.getDefaultInstance();
        }
    }

    static class RangeEndpoint implements Comparable<RangeEndpoint> {
        @SerializedName("value")
        long value;

        @Override
        public int compareTo(RangeEndpoint other) {
            return Long.compare(value, other.value);
        }
    }

    static class RangedPayload {
        @SerializedName("range")
        Range<RangeEndpoint> range;
    }

    static class Offsets {
        @SerializedName("offsets")
        final List<Pair<Integer, Long>> offsets = new ArrayList<>();
    }

    static class PairManager {
        final Offsets value = new Offsets();

        void saveV2(ImageWriter writer) throws IOException, SRMetaBlockException {
            var block = writer.getBlockWriter(SRMetaBlockID.SMALL_FILE_MGR, 1);
            block.writeJson(value);
            block.close();
        }

        void saveV3(ImageWriterV3 writer) throws IOException {
            try (SectionWriter section = writer.beginSection(SectionId.SMALL_FILE_MGR)) {
                for (Pair<Integer, Long> pair : value.offsets) {
                    section.writeEntry(encode(pair));
                }
            }
        }

        KafkaPartitionOffsetsPB.Entry encode(Pair<Integer, Long> pair) {
            return KafkaPartitionOffsetsPB.Entry.newBuilder().setPartition(pair.first).setOffset(pair.second).build();
        }

        List<Pair<SectionId, SectionLoader>> loaders() {
            return List.of(Pair.create(SectionId.SMALL_FILE_MGR, reader -> reader.readEntries(
                    KafkaPartitionOffsetsPB.Entry.parser(),
                    pb -> value.offsets.add(Pair.create(pb.getPartition(), pb.getOffset())))));
        }
    }

    static class MissingPairOffset extends PairManager {
        @Override
        KafkaPartitionOffsetsPB.Entry encode(Pair<Integer, Long> pair) {
            assert pair.second != null;
            return KafkaPartitionOffsetsPB.Entry.newBuilder().setPartition(pair.first).build();
        }
    }

    static class UnknownPayload extends Manager {
        Object untyped;

        @Override
        void saveV2(ImageWriter writer) throws IOException, SRMetaBlockException {
            var block = writer.getBlockWriter(SRMetaBlockID.SMALL_FILE_MGR, 1);
            block.writeJson(untyped);
            block.close();
        }
    }

    @Test
    public void followsStreamPayloadsAndGuardedRecovery() {
        Report report = check(Manager.class);
        assertTrue(report.passed(), report.issues().toString());
        assertEquals(List.of(Payload.class.getName()), report.v2PayloadTypes());
        assertEquals(1, report.obligations());
        assertTrue(report.covered().get(0).field().endsWith("#epoch:J"));
        assertTrue(report.covered().get(0).read().contains("#advance"));
    }

    @Test
    public void reportsMissingWriteAndReadSeparately() {
        assertIssue(check(MissingWrite.class), Code.MISSING_ENCODE, "#epoch:J");
        assertIssue(check(DiscardedBuilder.class), Code.MISSING_ENCODE, "#epoch:J");
        assertIssue(check(MissingRead.class), Code.MISSING_DECODE, "#epoch:J");
    }

    @Test
    public void checksScalarSlotsWrittenThroughGetters() {
        Report complete = check(GetterSave.class);
        assertTrue(complete.passed(), complete.issues().toString());
        assertIssue(check(GetterMissingRead.class), Code.MISSING_DECODE, "#epoch:J");
        assertIssue(check(UnverifiedGetter.class), Code.MISSING_DECODE, "#epoch:J");
    }

    @Test
    public void ignoresDiscardedLoaderRegistrations() {
        Report report = check(DiscardedLoader.class);
        assertTrue(report.issues().stream().anyMatch(issue -> issue.code() == Code.MISSING_CODEC), report.issues().toString());
        assertIssue(report, Code.MISSING_DECODE, "#epoch:J");
    }

    @Test
    public void rejectsLoaderRegisteredUnderTheWrongSection() {
        Report report = check(WrongSection.class);
        assertTrue(report.issues().stream().anyMatch(issue -> issue.code() == Code.MISSING_CODEC
                && issue.detail().contains("SMALL_FILE_MGR")), report.issues().toString());
    }

    @Test
    public void rejectsAnIncompatibleParserUnderTheCorrectSection() {
        Report report = check(MismatchedParser.class);
        assertTrue(report.issues().stream().anyMatch(issue -> issue.code() == Code.MISSING_CODEC
                && issue.detail().contains("SMALL_FILE_MGR") && issue.detail().contains("SmallFilePB")
                && issue.detail().contains("Int64ListPB")), report.issues().toString());
    }

    @Test
    public void findsNewFieldsWithoutAddingAnImageRule() {
        Report report = check(UnconvertedPayload.class);
        assertIssue(report, Code.MISSING_ENCODE, "#newEpoch:J");
        assertIssue(report, Code.MISSING_DECODE, "#newEpoch:J");
    }

    @Test
    public void detectsUnrestoredSubtypeWithOnlyInheritedFields() {
        var adapters = RuntimeTypeAdapterTypes.CLAZZ_TO_RUNTIME_TYPE_ADAPTOR_FACTORIES;
        var factory = RuntimeTypeAdapterFactory.of(Payload.class, "clazz").registerSubtype(Payload.class);
        var previous = adapters.put(Payload.class, factory);
        try {
            Report supported = check(Manager.class);
            assertTrue(supported.passed(), supported.issues().toString());

            factory.registerSubtype(JsonOnlySubtype.class);
            Report report = check(Manager.class);
            assertFalse(report.passed());
            assertTrue(report.inventoryComplete());
            assertEquals(1, report.issues().size());
            assertEquals(Code.MISSING_SUBTYPE_DECODE, report.issues().get(0).code());
            assertEquals(JsonOnlySubtype.class.getName(), report.issues().get(0).concreteType());
        } finally {
            if (previous == null) {
                adapters.remove(Payload.class);
            } else {
                adapters.put(Payload.class, previous);
            }
        }
    }

    @Test
    public void requiresAConcreteVariantResult() {
        withVariants(() -> {
            Report report = check(ChildOnly.class);
            assertEquals(1, report.issues().size(), report.issues().toString());
            assertEquals(Code.MISSING_SUBTYPE_DECODE, report.issues().get(0).code());
            assertEquals(Payload.class.getName(), report.issues().get(0).concreteType());
        });
    }

    @Test
    public void checksInheritedRecoveryForEachVariant() {
        withVariants(() -> {
            Report complete = check(VariantRecovery.class);
            assertTrue(complete.passed(), complete.issues().toString());
            assertMissingChildField(check(ChildMissingRead.class), Code.MISSING_DECODE);
            assertMissingChildField(check(StaticHelperRecovery.class), Code.MISSING_DECODE);
        });
    }

    @Test
    public void checksInheritedSavingForEachVariant() {
        withVariants(() -> {
            Report complete = check(VariantSave.class);
            assertTrue(complete.passed(), complete.issues().toString());
            assertMissingChildField(check(ChildMissingWrite.class), Code.MISSING_ENCODE);
        });
    }

    @Test
    public void followsConcreteResultsFromAnInstanceFactory() {
        withVariants(() -> {
            Report report = check(InstanceFactoryRecovery.class);
            assertTrue(report.passed(), report.issues().toString());
            assertEquals(2, report.obligations());
        });
    }

    @Test
    public void inventoriesSerializedRangeEndpoints() {
        ClassFiles classes = new ClassFiles();
        var types = new ImageTypes(classes, new ImageBytecode(classes));
        var fields = types.inventory(Set.of(RangedPayload.class)).fields();
        assertEquals(2, fields.size());
        assertTrue(fields.stream().anyMatch(property -> property.concrete() == RangeEndpoint.class
                && property.jsonName().equals("value")), fields.toString());
    }

    @Test
    public void checksBothMembersOfAPersistedPair() {
        Report complete = check(PairManager.class);
        assertTrue(complete.passed(), complete.issues().toString());
        assertEquals(3, complete.obligations());
        Report report = check(MissingPairOffset.class);
        assertIssue(report, Code.MISSING_ENCODE, "#second:Ljava/lang/Object;");
        assertEquals(1, report.issues().size(), report.issues().toString());
        assertEquals("com.starrocks.common.Pair<java.lang.Integer, java.lang.Long>", report.issues().get(0).concreteType());
    }

    private static void withVariants(Runnable test) {
        var adapters = RuntimeTypeAdapterTypes.CLAZZ_TO_RUNTIME_TYPE_ADAPTOR_FACTORIES;
        var old = adapters.put(Payload.class, RuntimeTypeAdapterFactory.of(Payload.class, "clazz")
                .registerSubtype(Payload.class).registerSubtype(JsonOnlySubtype.class));
        try {
            test.run();
        } finally {
            if (old == null) {
                adapters.remove(Payload.class);
            } else {
                adapters.put(Payload.class, old);
            }
        }
    }

    @Test
    public void refusesUnknownJsonPayload() {
        Report report = check(UnknownPayload.class);
        assertFalse(report.inventoryComplete());
        assertTrue(report.issues().stream().anyMatch(issue -> issue.code() == Code.UNKNOWN_IMAGE_ROOT_TYPE),
                report.issues().toString());
    }

    @Test
    public void inventoriesDirectStringWrites() {
        Map<Class<?>, String> fields = Map.of(
                SqlDigestBlackList.class, "#sqlDigestBlackList",
                HistoricalNodeMgr.class, "#computeResourceToNodeSet[key]");
        CoverageVerifier verifier = verifier(new ClassFiles());
        for (var entry : fields.entrySet()) {
            Report report = verifier.check(new Scope(entry.getKey(), "save", "save", "getImageV3Loaders"));
            assertTrue(report.passed(), report.issues().toString());
            assertTrue(report.covered().stream().anyMatch(field -> field.field().endsWith(entry.getValue())),
                    report.toString());
        }
    }

    private static void assertIssue(Report report, Code code, String field) {
        assertFalse(report.passed());
        assertTrue(report.issues().stream().anyMatch(issue ->
                issue.code() == code && issue.field() != null && issue.field().endsWith(field)), report.issues().toString());
    }

    private static void assertMissingChildField(Report report, Code code) {
        assertIssue(report, code, "#epoch:J");
        assertEquals(1, report.issues().size(), report.issues().toString());
        assertEquals(JsonOnlySubtype.class.getName(), report.issues().get(0).concreteType());
    }

    private static Report check(Class<?> manager) {
        return verifier(new ClassFiles()).check(new Scope(manager, "saveV2", "saveV3", "loaders"));
    }

    static CoverageVerifier verifier(ClassFiles classes) {
        ImageBytecode bytecode = new ImageBytecode(classes);
        return new CoverageVerifier(classes, bytecode, new ImageTypes(classes, bytecode));
    }
}
