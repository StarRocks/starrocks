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

import com.google.common.reflect.TypeToken;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.coverage.ClassFiles.Field;
import com.starrocks.persist.image.coverage.ClassFiles.Method;
import com.starrocks.persist.image.coverage.ClassFiles.Unresolved;
import com.starrocks.persist.image.coverage.ImageDispatch.Module;
import com.starrocks.persist.image.coverage.ImageTypes.Property;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.InvokeDynamicInsnNode;
import org.objectweb.asm.tree.JumpInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.TypeInsnNode;
import org.objectweb.asm.tree.VarInsnNode;
import org.objectweb.asm.tree.analysis.SourceValue;

import java.lang.reflect.ParameterizedType;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.starrocks.persist.image.coverage.CodecValues.COLLECTION_MUTATIONS;

final class CoverageVerifier implements Opcodes {
    private static final String JSON = "com/google/gson/Gson";
    private static final String MAP_KEY_SUFFIX = "[key]";
    private static final Set<String> NON_STATE_METHODS = Set.of(
            "toString", "hashCode", "equals", "debugString", "getCurrentState", "getServingState");
    private static final Set<String> V2_IO_TYPES = Set.of(
            ImageDispatch.V2_WRITER.getInternalName(), ImageDispatch.V2_BLOCK_WRITER,
            "java/io/DataOutput", "java/io/DataOutputStream");
    private static final Method BEGIN_SECTION = new Method(ImageDispatch.V3_WRITER, "beginSection",
            "(L" + ImageDispatch.IMAGE_PACKAGE + "SectionId;)L" + ImageDispatch.IMAGE_PACKAGE + "SectionWriter;");
    private static final String SECTION_WRITER = ImageDispatch.IMAGE_PACKAGE + "SectionWriter";
    private static final String SECTION_READER = ImageDispatch.IMAGE_PACKAGE + "SectionReader";

    enum Code {
        UNKNOWN_IMAGE_DISPATCH, UNKNOWN_IMAGE_ROOT_TYPE, MISSING_CODEC, MISSING_ENCODE,
        MISSING_DECODE, MISSING_SUBTYPE_DECODE, UNRESOLVED
    }

    record Issue(Code code, String scope, String concreteType, String field, String detail) {
    }

    record Scope(String name, Class<?> manager, Method saveV2, Module v3, String v2Site) {
        Scope(Class<?> manager, String saveV2, String saveV3, String loaders) {
            this(manager.getName(), manager, method(manager, saveV2, "(L" + ImageDispatch.V2_WRITER.getInternalName() + ";)V"),
                    new Module(method(manager, saveV3, "(L" + ImageDispatch.V3_WRITER + ";)V"),
                            method(manager, loaders, "()Ljava/util/List;"), List.of()), null);
        }

        private static Method method(Class<?> manager, String name, String descriptor) {
            return new Method(Type.getInternalName(manager), name, descriptor);
        }

        Method dispatch(Method method) {
            return method(manager, method.name(), method.descriptor());
        }
    }

    record Evidence(String field, String concreteType, String jsonName, String write, String read, String rule) {
    }

    record Report(String scope, String implementation, String v2Save, String v3Save, String v2Site,
                  boolean inventoryComplete, List<String> v2PayloadTypes, int obligations,
                  List<Evidence> covered, List<Issue> issues) {
        boolean passed() {
            return inventoryComplete && issues.isEmpty() && covered.size() == obligations;
        }
    }

    private enum Phase {
        INVENTORY, WRITE, READ
    }

    private record Accesses(Map<String, Method> sites, Map<String, Set<String>> directSlots) {
        void record(String field, Set<String> slots, Method method) {
            if (!slots.isEmpty()) {
                sites.putIfAbsent(field, method);
                directSlots.computeIfAbsent(field, ignored -> new LinkedHashSet<>()).addAll(slots);
            }
        }
    }

    private record Arguments(Map<Integer, Set<String>> receivers, Map<Integer, Set<String>> pairs,
                             Map<Integer, Set<String>> proto, Map<Integer, Set<SectionId>> sections,
                             Map<Integer, Map<String, Method>> model, Set<Integer> emittedBuilders) {
        private static final Arguments NONE = new Arguments(Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Set.of());
    }

    private record Invocation(Method method, String receiver, Arguments arguments, boolean constructs) {
    }

    private final ClassFiles classes;
    private final ImageBytecode bytecode;
    private final ImageTypes types;
    private final ImageDispatch dispatch;
    private final PbFields protobuf;
    private final CodecValues values;
    private final Map<Method, Method> resolved = new HashMap<>();
    private Set<String> inherited = Set.of();

    CoverageVerifier(ClassFiles classes, ImageBytecode bytecode, ImageTypes types) {
        this.classes = classes;
        this.bytecode = bytecode;
        this.types = types;
        this.dispatch = new ImageDispatch(classes, types);
        this.protobuf = new PbFields(classes);
        this.values = new CodecValues(classes);
    }

    Report check(Scope scope) {
        List<Issue> issues = new ArrayList<>();
        List<Evidence> covered = new ArrayList<>();
        Set<java.lang.reflect.Type> roots = new LinkedHashSet<>();
        Set<String> stringFields = new LinkedHashSet<>();
        List<Property> properties = List.of();
        boolean inventoryComplete = false;
        try {
            Set<Invocation> v2 = reachable(List.of(scope.dispatch(scope.saveV2())), Phase.INVENTORY);
            for (Invocation call : v2) {
                inventoryAtWrites(scope, call, roots, stringFields, issues);
            }
            var inventory = types.inventory(viableRoots(roots));
            properties = inventory.fields();
            inventoryComplete = issues.isEmpty();
            if (scope.v3() == null) {
                issues.add(issue(Code.MISSING_CODEC, scope, null, "No registered V3 codec"));
            } else {
                Set<String> inheritedFields = new HashSet<>();
                for (Property property : properties) {
                    if (inventory.variants().contains(property.concrete())
                            && !Type.getInternalName(property.concrete()).equals(property.field().owner())) {
                        inheritedFields.add(ImageFieldRules.key(property.field()));
                    }
                }
                inherited = inheritedFields;
                Set<Invocation> savers = reachable(List.of(scope.dispatch(scope.v3().save())), Phase.WRITE);
                Set<Invocation> readers = matchingReaders(scope, writtenSections(savers), issues);
                boolean savedInV2 = !roots.isEmpty() || !stringFields.isEmpty()
                        || hasCall(v2, ImageDispatch.V2_WRITER.getInternalName(), Set.of("getBlockWriter"));
                boolean savesInV3 = hasCall(savers, ImageDispatch.IMAGE_PACKAGE + "SectionWriter",
                        Set.of("writeEntry", "writeManager"));
                boolean loadsInV3 = hasCall(readers, ImageDispatch.IMAGE_PACKAGE + "SectionReader",
                        Set.of("readEntries", "readManager"));
                if (savedInV2 && (!savesInV3 || !loadsInV3)) {
                    issues.add(issue(Code.MISSING_CODEC, scope, null, "V3 dispatch has no image write or read"));
                }
                Accesses writes = accesses(savers, false, inherited);
                Accesses reads = accesses(readers, true, inherited);
                var unrestored = checkSubtypeRecovery(scope, inventory.variants(), readers, issues);
                for (Property property : properties) {
                    if (!unrestored.contains(Type.getInternalName(property.concrete()))) {
                        inspect(scope, property, writes, reads, inventory.variants(), readers, covered, issues);
                    }
                }
                inspectStringFields(scope, stringFields, writes, reads, covered, issues);
            }
        } catch (Unresolved e) {
            issues.add(issue(Code.UNRESOLVED, scope, null, e.getMessage()));
        }
        return new Report(scope.name(), scope.manager().getName(), scope.saveV2().toString(),
                scope.v3() == null ? null : scope.v3().save().toString(), scope.v2Site(), inventoryComplete,
                viableRoots(roots).stream().map(java.lang.reflect.Type::getTypeName).sorted().toList(),
                properties.size() + stringFields.size(), List.copyOf(covered), List.copyOf(issues));
    }

    private record SectionMessage(boolean manager, String type) {
        @Override
        public String toString() {
            return (manager ? "manager " : "entry ") + type.replace('/', '.');
        }
    }

    private Map<SectionId, Set<SectionMessage>> writtenSections(Set<Invocation> savers) {
        Map<SectionId, Set<SectionMessage>> sections = new LinkedHashMap<>();
        for (Invocation saver : savers) {
            var code = bytecode.code(saver.method());
            for (AbstractInsnNode insn : code.liveInstructions()) {
                if (!(insn instanceof MethodInsnNode call)) {
                    continue;
                }
                if (BEGIN_SECTION.equals(ImageBytecode.target(call))) {
                    sectionIds(code, call).forEach(id -> sections.computeIfAbsent(id, key -> new LinkedHashSet<>()));
                } else if (call.owner.equals(SECTION_WRITER) && Set.of("writeEntry", "writeManager").contains(call.name)) {
                    Set<SectionId> ids = writerSections(saver, code, code.operand(call, 1));
                    List<String> payloads = bytecode.types(code, code.operand(call, 0)).stream()
                            .map(ClassFiles::raw).map(Type::getInternalName)
                            .filter(name -> name.startsWith("com/starrocks/persist/proto/")).distinct().toList();
                    if (ids.isEmpty() || payloads.isEmpty()) {
                        throw new Unresolved("Cannot identify V3 section or payload at "
                                + saver.method() + ':' + code.line(call));
                    }
                    for (SectionId id : ids) {
                        Set<SectionMessage> messages = sections.computeIfAbsent(id, key -> new LinkedHashSet<>());
                        payloads.forEach(payload -> messages.add(new SectionMessage(call.name.equals("writeManager"), payload)));
                    }
                }
            }
        }
        return sections;
    }

    private Set<SectionId> sectionIds(ImageBytecode.Code code, MethodInsnNode begin) {
        Set<SectionId> ids = new LinkedHashSet<>();
        var value = code.operand(begin, 0);
        if (value != null) {
            for (AbstractInsnNode origin : value.insns) {
                if (origin instanceof FieldInsnNode constant && origin.getOpcode() == GETSTATIC) {
                    ids.add(dispatch.sectionId(constant));
                } else if (!(origin instanceof VarInsnNode) || code.method().instructions.indexOf(origin) < 0) {
                    throw new Unresolved("Cannot identify V3 section opened at " + code.id() + ':' + code.line(begin));
                }
            }
        }
        return ids;
    }

    private Set<SectionId> writerSections(Invocation caller, ImageBytecode.Code code, SourceValue value) {
        Set<SectionId> ids = new LinkedHashSet<>();
        if (value != null) {
            for (AbstractInsnNode origin : value.insns) {
                if (origin instanceof MethodInsnNode begin && BEGIN_SECTION.equals(ImageBytecode.target(begin))) {
                    ids.addAll(sectionIds(code, begin));
                } else if (origin instanceof VarInsnNode parameter && code.method().instructions.indexOf(origin) < 0) {
                    ids.addAll(caller.arguments().sections().getOrDefault(parameter.var, Set.of()));
                }
            }
        }
        return ids;
    }

    private Set<Invocation> matchingReaders(Scope scope, Map<SectionId, Set<SectionMessage>> written, List<Issue> issues) {
        List<ImageDispatch.Loader> registrations = scope.v3().loaderFactory() == null
                ? scope.v3().inlineLoaders().stream()
                        .map(loader -> new ImageDispatch.Loader(loader.section(), scope.dispatch(loader.callback()))).toList()
                : dispatch.loaders(scope.dispatch(scope.v3().loaderFactory()));
        Map<SectionId, ImageDispatch.Loader> loaders = new LinkedHashMap<>();
        for (var registration : registrations) {
            if (loaders.putIfAbsent(registration.section(), registration) != null) {
                issues.add(issue(Code.MISSING_CODEC, scope, null, "V3 section " + registration.section()
                        + " has duplicate loader registrations"));
            }
        }
        Set<Invocation> readers = new LinkedHashSet<>();
        for (var entry : written.entrySet()) {
            SectionId section = entry.getKey();
            var loader = loaders.get(section);
            if (loader == null) {
                issues.add(issue(Code.MISSING_CODEC, scope, null, "V3 section " + section + " has no registered loader"));
                continue;
            }
            var pending = new ArrayDeque<Invocation>();
            Map<String, Method> enclosing = new HashMap<>();
            for (Field field : loader.enclosingFields()) {
                String key = ImageFieldRules.key(field);
                enclosing.put(key, loader.callback());
                if (inherited.contains(key)) {
                    enclosing.put(boundField(key, Type.getInternalName(scope.manager())), loader.callback());
                }
            }
            Arguments arguments = new Arguments(Map.of(), Map.of(), Map.of(), Map.of(), Map.of(0, enclosing), Set.of());
            pending.add(new Invocation(classes.resolve(loader.callback()), loader.receiver(), arguments, false));
            Set<Invocation> sectionReaders = walk(pending, Phase.READ);
            Set<SectionMessage> loaded = readMessages(sectionReaders);
            if (!entry.getValue().equals(loaded)) {
                issues.add(issue(Code.MISSING_CODEC, scope, null, "V3 section " + section + " writes " + entry.getValue()
                        + " and reads " + loaded));
            } else {
                readers.addAll(sectionReaders);
            }
        }
        return readers;
    }

    private Set<SectionMessage> readMessages(Set<Invocation> readers) {
        Set<SectionMessage> messages = new LinkedHashSet<>();
        for (Invocation reader : readers) {
            var code = bytecode.code(reader.method());
            for (AbstractInsnNode insn : code.liveInstructions()) {
                if (!(insn instanceof MethodInsnNode call) || !call.owner.equals(SECTION_READER)
                        || !Set.of("readEntries", "readManager").contains(call.name)) {
                    continue;
                }
                var source = code.operand(call, Type.getArgumentTypes(call.desc).length - 1);
                boolean parsed = false;
                if (source != null) {
                    for (AbstractInsnNode origin : source.insns) {
                        if (origin instanceof MethodInsnNode parser && parser.name.equals("parser")) {
                            messages.add(new SectionMessage(call.name.equals("readManager"), parser.owner));
                            parsed = true;
                        }
                    }
                }
                if (!parsed) {
                    throw new Unresolved("Cannot identify V3 parser at " + reader.method() + ':' + code.line(call));
                }
            }
        }
        return messages;
    }

    private Set<String> checkSubtypeRecovery(Scope scope, Set<Class<?>> variants,
                                             Set<Invocation> readers, List<Issue> issues) {
        if (variants.isEmpty()) {
            return Set.of();
        }
        // A subtype can inherit all its V2 fields. Its fields would be covered by
        // other variants even if V3 never restores an instance of this subtype.
        Set<String> missing = new LinkedHashSet<>();
        for (Class<?> variant : variants) {
            // A bound manager is already constructed. Its loader restores state into that instance.
            if (variant != scope.manager()) {
                missing.add(Type.getInternalName(variant));
            }
        }
        for (Invocation invocation : readers) {
            if (missing.isEmpty()) {
                return missing;
            }
            Method method = invocation.method();
            if (invocation.constructs()) {
                missing.remove(method.owner());
            }
            // Replay consumers may also allocate catalog objects unrelated to the
            // protobuf decoder, for example when rebuilding derived table state.
            if (Arrays.stream(Type.getArgumentTypes(method.descriptor())).noneMatch(type -> type.getSort() == Type.OBJECT
                    && (type.getInternalName().startsWith("com/starrocks/persist/proto/")
                    || type.getInternalName().equals(ImageDispatch.IMAGE_PACKAGE + "SectionReader")))) {
                continue;
            }
            var code = bytecode.code(method);
            for (AbstractInsnNode insn : code.liveInstructions()) {
                int values = switch (insn.getOpcode()) {
                    case ARETURN, PUTFIELD, PUTSTATIC, AASTORE -> 1;
                    case INVOKESTATIC, INVOKEVIRTUAL, INVOKESPECIAL, INVOKEINTERFACE ->
                            Type.getArgumentTypes(((MethodInsnNode) insn).desc).length;
                    default -> 0;
                };
                for (int i = 0; i < values; i++) {
                    recordMaterializations(invocation, code, code.operand(insn, i), missing, new HashSet<>());
                }
            }
        }
        for (String variant : missing) {
            issues.add(new Issue(Code.MISSING_SUBTYPE_DECODE, scope.name(), variant.replace('/', '.'), null,
                    "V3 loading does not materialize the V2 Gson subtype"));
        }
        return missing;
    }

    private void recordMaterializations(Invocation invocation, ImageBytecode.Code code, SourceValue source,
                                        Set<String> missing, Set<AbstractInsnNode> seen) {
        if (source == null) {
            return;
        }
        for (AbstractInsnNode origin : source.insns) {
            if (seen.add(origin)) {
                if (origin.getOpcode() == CHECKCAST) {
                    recordMaterializations(invocation, code, code.operand(origin, 0), missing, seen);
                } else if (origin instanceof MethodInsnNode call && application(call.owner) && mayReturnVariant(call, missing)) {
                    Set<String> results = exactReceivers(invocation, code, new SourceValue(1, origin));
                    if (results != null) {
                        missing.removeAll(results);
                    }
                } else {
                    missing.remove(allocationType(origin));
                }
            }
        }
    }

    private boolean mayReturnVariant(MethodInsnNode call, Set<String> missing) {
        Type result = Type.getReturnType(call.desc);
        if (result.getSort() == Type.OBJECT && application(result.getInternalName())) {
            Class<?> declared = classes.javaClass(result.getInternalName());
            return missing.stream().anyMatch(type -> declared.isAssignableFrom(classes.javaClass(type)));
        }
        return false;
    }

    private String allocationType(AbstractInsnNode origin) {
        if (origin instanceof TypeInsnNode allocation && origin.getOpcode() == NEW) {
            return allocation.desc;
        }
        if (origin instanceof FieldInsnNode constant && constant.getOpcode() == GETSTATIC) {
            Type type = Type.getType(constant.desc);
            if (type.getSort() == Type.OBJECT
                    && java.lang.reflect.Modifier.isFinal(classes.javaClass(type.getInternalName()).getModifiers())) {
                return type.getInternalName();
            }
        }
        return null;
    }

    private boolean hasCall(Set<Invocation> methods, String owner, Set<String> names) {
        return methods.stream().flatMap(call -> Arrays.stream(classes.body(call.method()).instructions.toArray()))
                .anyMatch(insn -> insn instanceof MethodInsnNode call && call.owner.equals(owner) && names.contains(call.name));
    }

    private void inventoryAtWrites(Scope scope, Invocation invocation, Set<java.lang.reflect.Type> roots,
                                   Set<String> stringFields, List<Issue> issues) {
        Method entry = invocation.method();
        var method = classes.body(entry);
        if (Arrays.stream(method.instructions.toArray()).noneMatch(insn ->
                insn instanceof MethodInsnNode call && isV2PayloadSink(call))) {
            return;
        }
        var code = bytecode.code(entry);
        for (AbstractInsnNode insn : code.liveInstructions()) {
            if (!(insn instanceof MethodInsnNode call)) {
                continue;
            }
            if (isV2StringWrite(call)) {
                Map<String, Method> fields = new LinkedHashMap<>();
                traceFields(invocation, code, code.operand(call, 0), fields, Set.of(), new HashSet<>());
                if (fields.isEmpty()) {
                    issues.add(issue(Code.UNKNOWN_IMAGE_ROOT_TYPE, scope, null,
                            "V2 string payload at " + entry + ':' + code.line(call) + " has no source field"));
                }
                fields.keySet().stream().filter(field -> !fields.containsKey(field + MAP_KEY_SUFFIX))
                        .forEach(stringFields::add);
                continue;
            }
            Set<java.lang.reflect.Type> payloads = new LinkedHashSet<>();
            if (call.owner.equals(ImageDispatch.V2_BLOCK_WRITER) && call.name.equals("writeJson")
                    && call.desc.equals("(Ljava/lang/Object;)V")) {
                payloads.addAll(bytecode.types(code, code.operand(call, 0)));
                if (payloads.contains(classes.javaClass(entry.owner()))
                        && classes.javaClass(entry.owner()).isAssignableFrom(scope.manager())) {
                    payloads.remove(classes.javaClass(entry.owner()));
                    payloads.add(scope.manager());
                }
            } else if (call.owner.equals("com/starrocks/common/io/Text") && call.name.equals("writeString")) {
                SourceValue json = code.operand(call, 0);
                for (AbstractInsnNode origin : json.insns) {
                    if (origin instanceof MethodInsnNode gson && gson.owner.equals(JSON) && gson.name.equals("toJson")) {
                        payloads.addAll(bytecode.types(code, code.operand(gson, Type.getArgumentTypes(gson.desc).length - 1)));
                    }
                }
            } else {
                continue;
            }
            Set<java.lang.reflect.Type> concrete = viableRoots(payloads);
            if (concrete.isEmpty()) {
                issues.add(issue(Code.UNKNOWN_IMAGE_ROOT_TYPE, scope, null, "V2 JSON payload at " + entry + ':' + code.line(call)
                        + " has no model type (" + payloads + ')'));
            }
            roots.addAll(concrete);
        }
    }

    private static boolean isV2PayloadSink(MethodInsnNode call) {
        return call.owner.equals(ImageDispatch.V2_BLOCK_WRITER) && call.name.equals("writeJson")
                || call.owner.equals("com/starrocks/common/io/Text") && call.name.equals("writeString")
                || isV2StringWrite(call);
    }

    private static boolean isV2StringWrite(MethodInsnNode call) {
        return call.owner.equals(ImageDispatch.V2_BLOCK_WRITER) && call.name.equals("writeString")
                && call.desc.equals("(Ljava/lang/String;)V");
    }

    private static Set<java.lang.reflect.Type> viableRoots(Set<java.lang.reflect.Type> types) {
        Set<java.lang.reflect.Type> result = new LinkedHashSet<>();
        for (java.lang.reflect.Type candidate : types) {
            Class<?> raw = ClassFiles.raw(candidate);
            if (raw != Object.class && (candidate instanceof ParameterizedType || types.stream().noneMatch(other ->
                    other instanceof ParameterizedType && ClassFiles.raw(other) == raw))) {
                result.add(candidate);
            }
        }
        return result;
    }

    private Set<Invocation> reachable(List<Method> entries, Phase phase) {
        Deque<Invocation> pending = new ArrayDeque<>();
        entries.forEach(entry -> addInvocation(pending, entry, entry.owner(), Arguments.NONE));
        return walk(pending, phase);
    }

    private Set<Invocation> walk(Deque<Invocation> pending, Phase phase) {
        Set<Invocation> reached = new LinkedHashSet<>();
        while (!pending.isEmpty()) {
            Invocation current = pending.removeFirst();
            if (!reached.add(current)) {
                continue;
            }
            Method method = current.method();
            var body = classes.body(method);
            for (AbstractInsnNode insn : body.instructions.toArray()) {
                if (!(insn instanceof MethodInsnNode call)) {
                    continue;
                }
                if (eligible(ImageBytecode.target(call), phase)) {
                    ImageBytecode.Code code = bytecode.code(method);
                    if (phase == Phase.INVENTORY || codecCall(current, code, call, phase)) {
                        addCallTargets(pending, current, code, call, new HashSet<>(), false, phase);
                    }
                }
                findCallbacks(current, call, phase, pending);
            }
        }
        return reached;
    }

    private void addCallTargets(Collection<Invocation> targets, Invocation caller, ImageBytecode.Code code,
                                MethodInsnNode call, Set<Method> activeFactories, boolean requireBoundReceiver, Phase phase) {
        Method target = ImageBytecode.target(call);
        Type[] parameters = Type.getArgumentTypes(call.desc);
        boolean isStatic = call.getOpcode() == INVOKESTATIC;
        Set<String> receivers = isStatic ? null
                : exactReceivers(caller, code, code.operand(call, parameters.length), activeFactories);
        if (requireBoundReceiver && !isStatic && receivers == null) {
            return;
        }
        Arguments arguments = callArguments(caller, code, call, parameters, isStatic ? 0 : 1, activeFactories, phase);
        if (isStatic) {
            addInvocation(targets, target, null, arguments);
        } else {
            addInstanceTargets(targets, target, receivers, call.getOpcode() == INVOKESPECIAL, arguments);
        }
    }

    private Arguments callArguments(Invocation caller, ImageBytecode.Code code, MethodInsnNode call,
                                    Type[] parameters, int firstLocal, Set<Method> activeFactories, Phase phase) {
        Map<Integer, Set<String>> receivers = new HashMap<>();
        Map<Integer, Set<String>> pairs = new HashMap<>();
        Map<Integer, Set<String>> proto = new HashMap<>();
        Map<Integer, Set<SectionId>> sections = new HashMap<>();
        Map<Integer, Map<String, Method>> model = new HashMap<>();
        Set<Integer> builders = new HashSet<>();
        if (firstLocal == 1 && phase != Phase.INVENTORY) {
            SourceValue receiver = code.operand(call, parameters.length);
            recordModelArgument(caller, code, receiver, model, 0);
            if (phase == Phase.READ) {
                Set<String> slots = protoSources(caller, code, receiver);
                if (!slots.isEmpty()) {
                    proto.put(0, slots);
                }
            }
        }
        for (int i = 0, local = firstLocal; i < parameters.length; local += parameters[i++].getSize()) {
            Type parameter = parameters[i];
            SourceValue operand = code.operand(call, parameters.length - 1 - i);
            if (parameter.equals(Type.getObjectType(SECTION_WRITER))) {
                sections.put(local, writerSections(caller, code, operand));
            }
            if (phase == Phase.READ) {
                Set<String> slots = protoSources(caller, code, operand);
                if (!slots.isEmpty()) {
                    proto.put(local, slots);
                }
            }
            if (phase == Phase.WRITE && !protobufType(parameter)) {
                recordModelArgument(caller, code, operand, model, local);
            } else if (phase == Phase.WRITE && isBuilder(parameter)
                    && values.isEmittedBuilder(code, operand, caller.arguments().emittedBuilders())) {
                builders.add(local);
            }
            if (parameter.getSort() != Type.OBJECT || !application(parameter.getInternalName())) {
                continue;
            }
            Set<String> exact = exactReceivers(caller, code, operand, activeFactories);
            if (exact != null) {
                receivers.put(local, exact);
            }
            if (parameter.getInternalName().equals(ImageDispatch.PAIR)) {
                Set<String> types = pairTypes(caller, code, operand);
                if (!types.isEmpty()) {
                    pairs.put(local, types);
                }
            }
        }
        return new Arguments(Map.copyOf(receivers), Map.copyOf(pairs), Map.copyOf(proto), Map.copyOf(sections),
                Map.copyOf(model), Set.copyOf(builders));
    }

    private void recordModelArgument(Invocation caller, ImageBytecode.Code code, SourceValue source,
                                     Map<Integer, Map<String, Method>> model, int local) {
        Map<String, Method> fields = new HashMap<>();
        traceFields(caller, code, source, fields, inherited, new HashSet<>());
        if (!fields.isEmpty()) {
            model.put(local, Map.copyOf(fields));
        }
    }

    private void addInstanceTargets(Collection<Invocation> targets, Method target, Set<String> receivers,
                                    boolean special, Arguments arguments) {
        Method declared = resolve(target);
        if (special || declared != null && (classes.body(declared).access & ACC_PRIVATE) != 0) {
            if (receivers == null) {
                addInvocation(targets, target, target.owner(), arguments);
            } else {
                receivers.forEach(receiver -> addInvocation(targets, target, receiver, arguments));
            }
            return;
        }
        if (receivers == null) {
            receivers = new LinkedHashSet<>(types.implementations(target.owner()));
            receivers.addAll(types.gsonVariants(classes.javaClass(target.owner())));
            receivers.add(target.owner());
        }
        for (String receiver : receivers) {
            Method override = resolve(new Method(receiver, target.name(), target.descriptor()));
            addInvocation(targets, override == null ? target : override, receiver, arguments);
        }
    }

    private void addInvocation(Collection<Invocation> targets, Method target, String receiver, Arguments arguments) {
        Method method = resolve(target);
        if (method != null) {
            int access = classes.body(method).access;
            if ((access & (ACC_ABSTRACT | ACC_NATIVE)) == 0) {
                targets.add(new Invocation(method, (access & ACC_STATIC) == 0 ? receiver : null, arguments, false));
            }
        }
    }

    private Set<String> exactReceivers(Invocation current, ImageBytecode.Code code, SourceValue value) {
        return exactReceivers(current, code, value, new HashSet<>());
    }

    private Set<String> exactReceivers(Invocation current, ImageBytecode.Code code,
                                       SourceValue value, Set<Method> active) {
        Set<String> types = new LinkedHashSet<>();
        if (value == null) {
            return null;
        }
        for (AbstractInsnNode origin : value.insns) {
            if (origin.getOpcode() == ACONST_NULL) {
                continue;
            }
            if (origin instanceof VarInsnNode local) {
                if (code.method().instructions.indexOf(local) >= 0) {
                    continue; // The analyzer also keeps the original value loaded from this local.
                }
                if (local.var == 0 && current.receiver() != null) {
                    types.add(current.receiver());
                } else {
                    Set<String> bound = current.arguments().receivers().get(local.var);
                    if (bound == null) {
                        return null;
                    }
                    types.addAll(bound);
                }
            } else if (origin instanceof TypeInsnNode allocation && origin.getOpcode() == NEW) {
                types.add(allocation.desc);
            } else if (origin instanceof TypeInsnNode cast && origin.getOpcode() == CHECKCAST) {
                Set<String> narrowed = exactReceivers(current, code, code.operand(origin, 0), active);
                if (narrowed == null) {
                    return null;
                }
                Class<?> target = classes.javaClass(cast.desc);
                narrowed.stream().filter(type -> target.isAssignableFrom(classes.javaClass(type))).forEach(types::add);
            } else if (origin instanceof MethodInsnNode factory && application(factory.owner)
                    && Type.getReturnType(factory.desc).getSort() == Type.OBJECT
                    && application(Type.getReturnType(factory.desc).getInternalName())) {
                Set<String> results = factoryResults(current, code, factory, active);
                if (results == null) {
                    return null;
                }
                types.addAll(results);
            } else {
                return null;
            }
        }
        return types;
    }

    private Set<String> factoryResults(Invocation caller, ImageBytecode.Code callerCode,
                                       MethodInsnNode factory, Set<Method> active) {
        Method call = ImageBytecode.target(factory);
        // A loop can feed a call's own result back into its arguments.
        if (!active.add(call)) {
            return null;
        }
        try {
            List<Invocation> targets = new ArrayList<>();
            addCallTargets(targets, caller, callerCode, factory, active, true, Phase.INVENTORY);
            Set<String> result = new LinkedHashSet<>();
            for (Invocation target : targets) {
                var code = bytecode.code(target.method());
                for (AbstractInsnNode insn : code.liveInstructions()) {
                    if (insn.getOpcode() == ARETURN) {
                        Set<String> returned = exactReceivers(target, code, code.operand(insn, 0), active);
                        if (returned == null) {
                            return null;
                        }
                        result.addAll(returned);
                    }
                }
            }
            return result;
        } finally {
            active.remove(call);
        }
    }

    private void findCallbacks(Invocation caller, MethodInsnNode call, Phase phase, Deque<Invocation> pending) {
        Type[] arguments = Type.getArgumentTypes(call.desc);
        var code = bytecode.code(caller.method());
        MethodInsnNode consumer = CodecValues.callbackConsumer(code, call);
        for (int i = 0; i < arguments.length; i++) {
            if (arguments[i].getSort() != Type.OBJECT) {
                continue;
            }
            String type = arguments[i].getInternalName();
            if (!type.startsWith("java/util/function/") && !type.equals("java/lang/Runnable")
                    && !type.equals(ImageDispatch.IMAGE_PACKAGE + "SectionLoader")) {
                continue;
            }
            SourceValue source = code.operand(call, arguments.length - 1 - i);
            if (source == null) {
                continue;
            }
            for (AbstractInsnNode origin : source.insns) {
                if (origin instanceof InvokeDynamicInsnNode lambda) {
                    Method callback = ImageBytecode.callback(lambda);
                    if (callback != null && eligible(callback, phase)
                            && (phase == Phase.INVENTORY || callbackSite(caller, code, consumer, phase))) {
                        Handle handle = (Handle) lambda.bsmArgs[1];
                        if (handle.getTag() == H_INVOKESTATIC) {
                            Arguments bindings = callbackArguments(callback, caller, code, consumer, lambda, 0, 0, phase);
                            addInvocation(pending, callback, null, bindings);
                        } else if (handle.getTag() == H_NEWINVOKESPECIAL) {
                            pending.add(new Invocation(callback, callback.owner(), Arguments.NONE, true));
                        } else {
                            int captures = Type.getArgumentTypes(lambda.desc).length;
                            Set<String> receivers = captures == 0 ? null
                                    : exactReceivers(caller, code, code.operand(lambda, captures - 1));
                            Arguments bindings = callbackArguments(callback, caller, code, consumer, lambda,
                                    captures == 0 ? 0 : 1, 1, phase);
                            addInstanceTargets(pending, callback, receivers, handle.getTag() == H_INVOKESPECIAL, bindings);
                        }
                    }
                }
            }
        }
    }

    private Arguments callbackArguments(Method callback, Invocation caller, ImageBytecode.Code code, MethodInsnNode use,
                                        InvokeDynamicInsnNode lambda, int firstCapture, int firstLocal, Phase phase) {
        Map<Integer, Set<String>> receivers = new HashMap<>();
        Map<Integer, Set<String>> pairs = new HashMap<>();
        Map<Integer, Set<String>> proto = new HashMap<>();
        Map<Integer, Map<String, Method>> model = new HashMap<>();
        Map<Integer, Set<SectionId>> sections = new HashMap<>();
        Set<Integer> builders = new HashSet<>();
        int captureCount = Type.getArgumentTypes(lambda.desc).length;
        Type[] parameters = Type.getArgumentTypes(callback.descriptor());
        if (firstLocal == 1 && (captureCount != 0 || use.getOpcode() != INVOKESTATIC)) {
            SourceValue source = captureCount == 0 ? code.operand(use, Type.getArgumentTypes(use.desc).length)
                    : code.operand(lambda, captureCount - 1);
            if (phase == Phase.READ && captureCount == 0) {
                Set<String> slots = callbackReadSlots(caller, code, use, source);
                if (!slots.isEmpty()) {
                    proto.put(0, slots);
                }
            }
            if (phase != Phase.INVENTORY && (captureCount != 0 || phase == Phase.WRITE)) {
                recordModelArgument(caller, code, source, model, 0);
            }
        }
        for (int i = 0, local = firstLocal; i < parameters.length; local += parameters[i++].getSize()) {
            int capture = firstCapture + i;
            if (capture < captureCount) {
                SourceValue source = code.operand(lambda, captureCount - 1 - capture);
                if (phase == Phase.WRITE && parameters[i].equals(Type.getObjectType(SECTION_WRITER))) {
                    sections.put(local, writerSections(caller, code, source));
                }
                Set<String> types = parameters[i].getSort() == Type.OBJECT
                        && application(parameters[i].getInternalName()) ? exactReceivers(caller, code, source) : null;
                if (types != null) {
                    receivers.put(local, types);
                }
                if (phase == Phase.READ) {
                    Set<String> slots = protoSources(caller, code, source);
                    if (!slots.isEmpty()) {
                        proto.put(local, slots);
                    }
                } else if (phase == Phase.WRITE && !protobufType(parameters[i])) {
                    recordModelArgument(caller, code, source, model, local);
                } else if (phase == Phase.WRITE && isBuilder(parameters[i])
                        && values.isEmittedBuilder(code, source, caller.arguments().emittedBuilders())) {
                    builders.add(local);
                }
            } else if (use.getOpcode() != INVOKESTATIC) {
                SourceValue source = code.operand(use, Type.getArgumentTypes(use.desc).length);
                if (phase == Phase.READ) {
                    Set<String> slots = callbackReadSlots(caller, code, use, source);
                    if (!slots.isEmpty()) {
                        proto.put(local, slots);
                    }
                } else if (phase == Phase.WRITE) {
                    recordModelArgument(caller, code, source, model, local);
                }
            }
            if (parameters[i].equals(Type.getObjectType(ImageDispatch.PAIR))) {
                Set<String> types = capture < captureCount
                        ? pairTypes(caller, code, code.operand(lambda, captureCount - 1 - capture))
                        : callbackPairs(code, use, capture - captureCount);
                if (!types.isEmpty()) {
                    pairs.put(local, types);
                }
            }
        }
        return new Arguments(Map.copyOf(receivers), Map.copyOf(pairs), Map.copyOf(proto), Map.copyOf(sections),
                Map.copyOf(model), Set.copyOf(builders));
    }

    private Set<String> callbackReadSlots(Invocation caller, ImageBytecode.Code code, MethodInsnNode use, SourceValue source) {
        if (!use.owner.equals(SECTION_READER)) {
            return protoSources(caller, code, source);
        }
        Type[] parameters = Type.getArgumentTypes(use.desc);
        SourceValue parser = code.operand(use, parameters.length - 1);
        if (parser == null) {
            return Set.of();
        }
        Set<String> slots = new LinkedHashSet<>();
        for (AbstractInsnNode origin : parser.insns) {
            if (origin instanceof MethodInsnNode factory && factory.name.equals("parser")) {
                slots.add(sectionEntry(factory.owner));
            }
        }
        return slots;
    }

    private static String sectionEntry(String owner) {
        return owner.substring(owner.lastIndexOf('/') + 1).replace('$', '.') + "#<entry>";
    }

    private Set<String> callbackPairs(ImageBytecode.Code code, MethodInsnNode call, int argument) {
        // A compiler-generated lambda parameter erases Pair<F, S>. Recover that
        // signature from the collection passed to Stream.map or Map.forEach.
        if (call.getOpcode() == INVOKESTATIC) {
            return Set.of();
        }
        Class<?> source = switch (call.name) {
            case "map", "flatMap", "filter" -> argument == 0 ? Stream.class : null;
            case "forEach" -> call.owner.equals("java/util/stream/Stream") ? Stream.class
                    : call.owner.equals("java/lang/Iterable") || call.owner.equals("java/util/List") ? Iterable.class : Map.class;
            default -> null;
        };
        if (source == null || argument >= source.getTypeParameters().length) {
            return Set.of();
        }
        Set<String> pairs = new LinkedHashSet<>();
        for (var type : bytecode.types(code, code.operand(call, Type.getArgumentTypes(call.desc).length))) {
            if (source.isAssignableFrom(ClassFiles.raw(type))) {
                String pair = ImageTypes.pairType(TypeToken.of(type).resolveType(source.getTypeParameters()[argument]).getType());
                if (pair != null) {
                    pairs.add(pair);
                }
            }
        }
        return pairs;
    }

    private static boolean eligible(Method method, Phase phase) {
        if (!application(method.owner()) || NON_STATE_METHODS.contains(method.name())) {
            return false;
        }
        return phase != Phase.INVENTORY || Arrays.stream(Type.getArgumentTypes(method.descriptor())).anyMatch(type ->
                type.getSort() == Type.OBJECT && V2_IO_TYPES.contains(type.getInternalName()));
    }

    private static boolean application(String owner) {
        return owner.startsWith("com/starrocks/") && !owner.startsWith("com/starrocks/persist/proto/")
                && !owner.startsWith("com/starrocks/thrift/") && !owner.startsWith("com/starrocks/proto/");
    }

    private Method resolve(Method method) {
        if (!resolved.containsKey(method)) {
            Method body;
            try {
                body = classes.resolve(method);
            } catch (Unresolved e) {
                body = null;
            }
            resolved.put(method, body != null && application(body.owner()) ? body : null);
        }
        return resolved.get(method);
    }

    private Accesses accesses(Set<Invocation> reached, boolean recovery, Set<String> inherited) {
        Accesses evidence = new Accesses(new LinkedHashMap<>(), new HashMap<>());
        for (Invocation invocation : reached) {
            Method method = invocation.method();
            var code = bytecode.code(method);
            Set<AbstractInsnNode> emittedBuilders = recovery ? Set.of()
                    : values.emittedBuilders(code, invocation.arguments().emittedBuilders());
            for (AbstractInsnNode insn : code.liveInstructions()) {
                if (recovery && insn instanceof FieldInsnNode assignment && insn.getOpcode() == PUTFIELD
                        && application(assignment.owner)) {
                    Field field = classes.resolve(new Field(assignment.owner, assignment.name, assignment.desc));
                    if (field.owner().equals(ImageDispatch.PAIR)) {
                        continue;
                    }
                    Set<String> slots = protoSources(invocation, code, code.operand(insn, 0));
                    var conditional = conditionalBooleanRead(code, assignment, code.operand(insn, 0));
                    if (conditional != null) {
                        slots.add(protoKey(conditional));
                    }
                    Map<String, Method> fields = new HashMap<>();
                    SourceValue owner = code.operand(insn, 1);
                    recordFieldUse(invocation, code, field, owner, fields, inherited);
                    traceFields(invocation, code, owner, fields, inherited, new HashSet<>());
                    fields.keySet().forEach(key -> evidence.record(key, slots, method));
                } else if (recovery && insn.getOpcode() >= IASTORE && insn.getOpcode() <= SASTORE) {
                    Set<String> slots = protoSources(invocation, code, code.operand(insn, 0));
                    Map<String, Method> fields = new HashMap<>();
                    traceFields(invocation, code, code.operand(insn, 2), fields, inherited, new HashSet<>());
                    fields.keySet().forEach(key -> evidence.record(key, slots, method));
                } else if (insn instanceof MethodInsnNode call) {
                    recordProtoAccess(evidence, call, invocation, recovery, inherited, emittedBuilders);
                    if (!recovery) {
                        if (call.owner.equals(SECTION_WRITER) && Set.of("writeEntry", "writeManager").contains(call.name)) {
                            Map<String, Method> fields = new HashMap<>();
                            SourceValue payload = code.operand(call, 0);
                            traceFields(invocation, code, payload, fields, inherited, new HashSet<>());
                            for (var type : bytecode.types(code, payload)) {
                                String name = Type.getInternalName(ClassFiles.raw(type));
                                if (name.startsWith("com/starrocks/persist/proto/")) {
                                    fields.keySet().forEach(key -> evidence.record(key, Set.of(sectionEntry(name)), method));
                                }
                            }
                        }
                        continue;
                    }
                    if (call.owner.equals(ImageDispatch.PAIR)
                            && (call.name.equals("create") || call.name.equals("<init>"))
                            && Type.getArgumentTypes(call.desc).length == 2) {
                        recordPairRead(evidence, invocation, call);
                    }
                    if (call.getOpcode() != INVOKESTATIC && COLLECTION_MUTATIONS.contains(call.name)) {
                        int args = Type.getArgumentTypes(call.desc).length;
                        Set<String> slots = new LinkedHashSet<>();
                        for (int i = 0; i < args; i++) {
                            slots.addAll(protoSources(invocation, code, code.operand(call, i)));
                        }
                        Map<String, Method> fields = new HashMap<>();
                        traceFields(invocation, code, code.operand(call, args), fields, inherited, new HashSet<>());
                        fields.keySet().forEach(key -> evidence.record(key, slots, method));
                    }
                }
            }
        }
        return evidence;
    }

    private Set<String> fieldReceivers(Invocation invocation, ImageBytecode.Code code, SourceValue value, boolean writing) {
        Set<String> exact = exactReceivers(invocation, code, value);
        if (exact != null) {
            return exact;
        }
        Set<String> result = new LinkedHashSet<>();
        for (var type : bytecode.types(code, value)) {
            Class<?> raw = ClassFiles.raw(type);
            String owner = Type.getInternalName(raw);
            if (!application(owner)) {
                continue;
            }
            if (writing) {
                // A field read in a polymorphic save collection applies to its registered Gson variants.
                result.addAll(types.gsonVariants(raw));
            }
            if (!java.lang.reflect.Modifier.isAbstract(raw.getModifiers()) && !raw.isInterface()) {
                result.add(owner);
            }
        }
        return result;
    }

    private static String boundField(String field, String receiver) {
        return field + "@" + receiver;
    }

    private PbFields.Accessor conditionalBooleanRead(ImageBytecode.Code code, FieldInsnNode assignment, SourceValue value) {
        if (!assignment.desc.equals("Z") || value == null || value.insns.size() != 2) {
            return null;
        }
        // A short-circuit boolean expression puts either 0 or 1 on the stack.
        // The protobuf getter can feed the branch selecting those constants.
        var arms = value.insns.stream().sorted(Comparator.comparingInt(code.method().instructions::indexOf)).toList();
        int first = arms.get(0).getOpcode();
        int second = arms.get(1).getOpcode();
        if (!(first == ICONST_0 && second == ICONST_1 || first == ICONST_1 && second == ICONST_0)) {
            return null;
        }
        AbstractInsnNode preceding = arms.get(0).getPrevious();
        while (preceding != null && preceding.getOpcode() < 0) {
            preceding = preceding.getPrevious();
        }
        if (!(preceding instanceof JumpInsnNode branch) || branch.getOpcode() != IFEQ && branch.getOpcode() != IFNE) {
            return null;
        }
        AbstractInsnNode target = branch.label.getNext();
        while (target != null && target.getOpcode() < 0) {
            target = target.getNext();
        }
        SourceValue condition = code.operand(branch, 0);
        if (target == arms.get(1) && condition != null && condition.insns.size() == 1
                && condition.insns.iterator().next() instanceof MethodInsnNode getter
                && Type.getReturnType(getter.desc).equals(Type.BOOLEAN_TYPE)) {
            return protoAccessor(getter, true);
        }
        return null;
    }

    private void recordPairRead(Accesses evidence, Invocation invocation, MethodInsnNode creation) {
        Method method = invocation.method();
        var code = bytecode.code(method);
        SourceValue first = code.operand(creation, 1);
        SourceValue second = code.operand(creation, 0);
        Set<String> firstSlots = protoSources(invocation, code, first);
        Set<String> secondSlots = protoSources(invocation, code, second);
        if (firstSlots.isEmpty() && secondSlots.isEmpty()) {
            return;
        }
        for (var firstType : bytecode.types(code, first)) {
            for (var secondType : bytecode.types(code, second)) {
                String pair = ImageTypes.pairType(new ClassFiles.Parameterized(
                        classes.javaClass(ImageDispatch.PAIR), List.of(firstType, secondType)));
                if (pair != null) {
                    recordPairMember(evidence, method, pair, "first", firstSlots);
                    recordPairMember(evidence, method, pair, "second", secondSlots);
                }
            }
        }
    }

    private static void recordPairMember(Accesses evidence, Method method, String pair, String member, Set<String> slots) {
        if (!slots.isEmpty()) {
            String key = boundField(pairField(member), pair);
            evidence.record(key, slots, method);
        }
    }

    private Set<String> protoSources(Invocation invocation, ImageBytecode.Code code, SourceValue source) {
        Set<String> slots = new LinkedHashSet<>();
        traceProto(invocation, code, source, slots, new HashSet<>());
        return slots;
    }

    private void traceProto(Invocation invocation, ImageBytecode.Code code, SourceValue source,
                            Set<String> slots, Set<AbstractInsnNode> seen) {
        if (source == null) {
            return;
        }
        for (AbstractInsnNode origin : source.insns) {
            if (!seen.add(origin)) {
                continue;
            }
            if (origin instanceof VarInsnNode parameter && code.method().instructions.indexOf(parameter) < 0) {
                slots.addAll(invocation.arguments().proto().getOrDefault(parameter.var, Set.of()));
            } else if (origin instanceof MethodInsnNode call) {
                var accessor = protoAccessor(call, true);
                if (accessor != null) {
                    slots.add(protoKey(accessor));
                } else if (call.name.startsWith("has") && call.owner.startsWith("com/starrocks/persist/proto/")
                        && protobuf.presenceOnlyField(call.owner, call.name) != null) {
                    var field = protobuf.presenceOnlyField(call.owner, call.name);
                    slots.add(protoKey(field));
                } else if (CodecValues.valueOperation(call)) {
                    int operands = Type.getArgumentTypes(call.desc).length + (call.getOpcode() == INVOKESTATIC ? 0 : 1);
                    for (int i = 0; i < operands; i++) {
                        traceProto(invocation, code, code.operand(call, i), slots, seen);
                    }
                } else {
                    followReturn(invocation, code, call, (callee, body, returned) -> {
                        Set<String> sources = new LinkedHashSet<>();
                        traceProto(callee, body, returned, sources, new HashSet<>());
                        slots.addAll(sources);
                    }, false);
                }
                values.aggregateInputs(code, origin, input -> traceProto(invocation, code, input, slots, seen));
            } else if (origin instanceof FieldInsnNode field && field.getOpcode() == GETFIELD) {
                traceProto(invocation, code, code.operand(origin, 0), slots, seen);
            } else {
                values.aggregateInputs(code, origin, input -> traceProto(invocation, code, input, slots, seen));
                CodecValues.traceOperands(code, origin, (operand) -> traceProto(invocation, code, operand, slots, seen));
            }
            if (CodecValues.aggregateValue(origin)) {
                slots.addAll(callbackMutations(invocation, code, origin));
            }
            if (origin.getOpcode() == NEW) {
                for (var condition : CodecValues.enclosingConditions(code, origin)) {
                    if (condition.insns.stream().anyMatch(insn -> insn instanceof MethodInsnNode test
                            && test.owner.startsWith("com/starrocks/persist/proto/")
                            && test.name.startsWith("has")
                            && protobuf.presenceOnlyField(test.owner, test.name) != null)) {
                        traceProto(invocation, code, condition, slots, seen);
                    }
                }
            }
        }
    }

    private final Map<Method, List<MethodInsnNode>> collectionLoops = new HashMap<>();
    private final Set<AbstractInsnNode> tracingCollection = new HashSet<>();

    private Set<String> callbackMutations(Invocation caller, ImageBytecode.Code code, AbstractInsnNode collection) {
        if (!tracingCollection.add(collection)) {
            return Set.of();
        }
        Set<String> slots = new LinkedHashSet<>();
        try {
            for (MethodInsnNode loop : collectionLoops.computeIfAbsent(code.id(), ignored -> code.liveInstructions().stream()
                    .filter(insn -> insn instanceof MethodInsnNode call && call.getOpcode() != INVOKESTATIC
                            && (call.name.equals("forEach") && Type.getArgumentTypes(call.desc).length == 1
                            || call.owner.equals(SECTION_READER) && call.name.equals("readEntries")))
                    .map(MethodInsnNode.class::cast).toList())) {
                SourceValue callback = code.operand(loop, 0);
                if (callback == null) {
                    continue;
                }
                for (AbstractInsnNode origin : callback.insns) {
                    if (origin instanceof InvokeDynamicInsnNode lambda && ImageBytecode.callback(lambda) != null) {
                        traceCallbackMutation(caller, code, loop, lambda, collection, slots);
                    }
                }
            }
        } finally {
            tracingCollection.remove(collection);
        }
        return slots;
    }

    private void traceCallbackMutation(Invocation caller, ImageBytecode.Code code, MethodInsnNode loop,
                                       InvokeDynamicInsnNode lambda, AbstractInsnNode collection, Set<String> slots) {
        int captureCount = Type.getArgumentTypes(lambda.desc).length;
        Method target = resolve(ImageBytecode.callback(lambda));
        if (target == null || captureCount == 0) {
            return;
        }
        boolean isStatic = (classes.body(target).access & ACC_STATIC) != 0;
        int firstCapture = isStatic ? 0 : 1;
        Set<Integer> collectionLocals = new HashSet<>();
        Type[] parameters = Type.getArgumentTypes(target.descriptor());
        for (int i = 0, local = firstCapture; i + firstCapture < captureCount && i < parameters.length;
                local += parameters[i++].getSize()) {
            SourceValue capture = code.operand(lambda, captureCount - 1 - firstCapture - i);
            if (capture != null && capture.insns.contains(collection)) {
                collectionLocals.add(local);
            }
        }
        if (collectionLocals.isEmpty()) {
            return;
        }
        Arguments bindings = callbackArguments(target, caller, code, loop, lambda, firstCapture, firstCapture, Phase.READ);
        Invocation callback = new Invocation(target, isStatic ? null : target.owner(), bindings, false);
        var body = bytecode.code(target);
        for (AbstractInsnNode insn : body.liveInstructions()) {
            if (insn instanceof MethodInsnNode update && update.getOpcode() != INVOKESTATIC
                    && COLLECTION_MUTATIONS.contains(update.name)) {
                int arguments = Type.getArgumentTypes(update.desc).length;
                SourceValue receiver = body.operand(update, arguments);
                if (receiver != null && receiver.insns.stream().anyMatch(value -> value instanceof VarInsnNode parameter
                        && body.method().instructions.indexOf(parameter) < 0 && collectionLocals.contains(parameter.var))) {
                    for (int i = 0; i < arguments; i++) {
                        slots.addAll(protoSources(callback, body, body.operand(update, i)));
                    }
                }
            }
        }
    }

    private void recordProtoAccess(Accesses evidence, MethodInsnNode call, Invocation invocation, boolean recovery,
                                   Set<String> inherited, Set<AbstractInsnNode> emittedBuilders) {
        var accessor = protoAccessor(call, recovery);
        if (accessor == null) {
            return;
        }
        Method method = invocation.method();
        String slot = protoKey(accessor);
        var code = bytecode.code(method);
        int arguments = Type.getArgumentTypes(call.desc).length;
        if (!recovery && java.util.Collections.disjoint(
                emittedBuilders, values.builderOrigins(code, code.operand(call, arguments), new HashSet<>()))) {
            return;
        }
        evidence.sites().putIfAbsent(slot, method);
        if (!recovery) {
            for (int i = 0; i < arguments; i++) {
                Map<String, Method> fields = new HashMap<>();
                traceFields(invocation, code, code.operand(call, i), fields, inherited, new HashSet<>());
                fields.keySet().forEach(key -> evidence.record(key, Set.of(slot), method));
            }
            if (accessor.field().getJavaType() == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE
                    && accessor.field().getMessageType().getFields().isEmpty()) {
                for (SourceValue condition : CodecValues.enclosingConditions(code, call)) {
                    Map<String, Method> fields = new HashMap<>();
                    traceFields(invocation, code, condition, fields, inherited, new HashSet<>());
                    fields.keySet().forEach(key -> evidence.record(key, Set.of(slot), method));
                }
            }
        }
    }

    private static boolean protobufType(Type type) {
        return type.getSort() == Type.OBJECT && type.getInternalName().startsWith("com/starrocks/persist/proto/");
    }

    private static boolean isBuilder(Type type) {
        return protobufType(type) && type.getInternalName().endsWith("$Builder");
    }

    private boolean codecCall(Invocation caller, ImageBytecode.Code code, MethodInsnNode call, Phase phase) {
        Type[] arguments = Type.getArgumentTypes(call.desc);
        if (Arrays.stream(arguments).anyMatch(type -> type.getSort() == Type.OBJECT
                && (type.getInternalName().equals(ImageDispatch.V3_WRITER)
                    || type.getInternalName().equals(ImageDispatch.IMAGE_PACKAGE + "SectionWriter")
                    || type.getInternalName().equals(ImageDispatch.IMAGE_PACKAGE + "SectionReader")))) {
            return true;
        }
        if (phase == Phase.WRITE) {
            Set<Integer> liveParameters = caller.arguments().emittedBuilders();
            if (values.writeDependencies(code, liveParameters).contains(call)) {
                return true;
            }
            for (int i = 0; i < arguments.length; i++) {
                if (isBuilder(arguments[i]) && values.isEmittedBuilder(code,
                        code.operand(call, arguments.length - 1 - i), liveParameters)) {
                    return true;
                }
            }
            return false;
        }
        if (protobufType(Type.getReturnType(call.desc)) || Arrays.stream(arguments).anyMatch(CoverageVerifier::protobufType)) {
            return true;
        }
        for (int i = 0; i < arguments.length; i++) {
            if (!protoSources(caller, code, code.operand(call, i)).isEmpty()) {
                return true;
            }
        }
        return false;
    }


    private boolean callbackSite(Invocation caller, ImageBytecode.Code code, MethodInsnNode call, Phase phase) {
        if (call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "SectionReader")) {
            return true;
        }
        if (call.getOpcode() == INVOKESTATIC) {
            return false;
        }
        if (phase == Phase.READ) {
            return !protoSources(caller, code, code.operand(call, Type.getArgumentTypes(call.desc).length)).isEmpty();
        }
        return (call.owner.startsWith("java/util/") || call.owner.startsWith("com/google/common/collect/"))
                && (call.name.equals("forEach") || Set.of("map", "flatMap", "collect").contains(call.name)
                    && values.writeDependencies(code, caller.arguments().emittedBuilders()).contains(call));
    }

    private PbFields.Accessor protoAccessor(MethodInsnNode call, boolean recovery) {
        if (call.getOpcode() == INVOKESTATIC || !call.owner.startsWith("com/starrocks/persist/proto/")
                || (recovery ? !call.name.startsWith("get") : !call.name.startsWith("set")
                && !call.name.startsWith("put") && !call.name.startsWith("add"))) {
            return null;
        }
        var accessor = protobuf.findAccessor(call.owner, call.name, Type.getArgumentTypes(call.desc).length);
        if (accessor == null) {
            return null;
        }
        return recovery == (accessor.action() == PbFields.Action.GET) ? accessor : null;
    }

    private static String protoKey(PbFields.Accessor accessor) {
        return protoKey(accessor.field());
    }

    private static String protoKey(com.google.protobuf.Descriptors.FieldDescriptor field) {
        var owner = field.getContainingType();
        String name = owner.getName();
        for (var parent = owner.getContainingType(); parent != null; parent = parent.getContainingType()) {
            name = parent.getName() + '.' + name;
        }
        return name + '#' + field.getName();
    }

    private void traceFields(Invocation invocation, ImageBytecode.Code code, SourceValue source,
                             Map<String, Method> result, Set<String> inherited, Set<AbstractInsnNode> seen) {
        if (source == null) {
            return;
        }
        for (AbstractInsnNode insn : source.insns) {
            if (!seen.add(insn)) {
                continue;
            }
            if (insn instanceof VarInsnNode parameter && code.method().instructions.indexOf(insn) < 0) {
                invocation.arguments().model().getOrDefault(parameter.var, Map.of()).forEach(result::putIfAbsent);
            } else if (insn instanceof FieldInsnNode member && member.getOpcode() == GETFIELD && application(member.owner)) {
                Field field = classes.resolve(new Field(member.owner, member.name, member.desc));
                SourceValue object = code.operand(member, 0);
                recordFieldUse(invocation, code, field, object, result, inherited);
                traceFields(invocation, code, object, result, inherited, seen);
            } else if (insn.getOpcode() == CHECKCAST) {
                traceFields(invocation, code, code.operand(insn, 0), result, inherited, seen);
            } else if (insn instanceof MethodInsnNode call) {
                int arguments = Type.getArgumentTypes(call.desc).length;
                SourceValue receiver = call.getOpcode() == INVOKESTATIC ? null : code.operand(call, arguments);
                if (call.owner.equals("java/util/Map$Entry") && call.name.equals("getKey")) {
                    Map<String, Method> fields = new HashMap<>();
                    traceFields(invocation, code, receiver, fields, inherited, seen);
                    fields.forEach((field, method) -> {
                        result.putIfAbsent(field, method);
                        result.putIfAbsent(field + MAP_KEY_SUFFIX, method);
                    });
                } else if (CodecValues.valueOperation(call)) {
                    for (int i = 0; i < arguments + (receiver == null ? 0 : 1); i++) {
                        traceFields(invocation, code, code.operand(insn, i), result, inherited, seen);
                    }
                } else if (receiver != null && (COLLECTION_MUTATIONS.contains(call.name)
                        || arguments == 0 && protobufType(Type.getReturnType(call.desc)))) {
                    traceFields(invocation, code, receiver, result, inherited, seen);
                } else if (receiver != null && arguments == 0 && application(call.owner)) {
                    Field getter = simpleGetter(call);
                    if (getter != null) {
                        recordFieldUse(invocation, code, getter, receiver, result, inherited);
                        traceFields(invocation, code, receiver, result, inherited, seen);
                    } else {
                        followReturn(invocation, code, call,
                                (callee, body, returned) ->
                                        traceFields(callee, body, returned, result, inherited, new HashSet<>()),
                                true);
                    }
                } else {
                    followReturn(invocation, code, call,
                            (callee, body, returned) -> traceFields(callee, body, returned, result, inherited, new HashSet<>()),
                            true);
                }
                values.aggregateInputs(code, insn, operand -> traceFields(invocation, code, operand, result, inherited, seen));
            } else {
                values.aggregateInputs(code, insn, operand -> traceFields(invocation, code, operand, result, inherited, seen));
                CodecValues.traceOperands(code, insn, operand -> traceFields(invocation, code, operand, result, inherited, seen));
            }
        }
    }

    @FunctionalInterface
    private interface ReturnTrace {
        void accept(Invocation invocation, ImageBytecode.Code code, SourceValue source);
    }

    private final Set<Method> tracingReturns = new HashSet<>();

    private void followReturn(Invocation caller, ImageBytecode.Code code, MethodInsnNode call,
                              ReturnTrace trace, boolean writing) {
        Method target = ImageBytecode.target(call);
        if (!eligible(target, Phase.READ) || Type.getReturnType(call.desc).equals(Type.VOID_TYPE)
                || !tracingReturns.add(target)) {
            return;
        }
        try {
            List<Invocation> invocations = new ArrayList<>();
            addCallTargets(invocations, caller, code, call, new HashSet<>(), false, writing ? Phase.WRITE : Phase.READ);
            for (Invocation invocation : invocations) {
                var body = bytecode.code(invocation.method());
                for (AbstractInsnNode instruction : body.liveInstructions()) {
                    int opcode = instruction.getOpcode();
                    if (opcode >= IRETURN && opcode <= ARETURN) {
                        trace.accept(invocation, body, body.operand(instruction, 0));
                    }
                }
            }
        } finally {
            tracingReturns.remove(target);
        }
    }

    private void recordFieldUse(Invocation invocation, ImageBytecode.Code code, Field field, SourceValue receiver,
                                Map<String, Method> result, Set<String> inherited) {
        String key = ImageFieldRules.key(field);
        if (field.owner().equals(ImageDispatch.PAIR)) {
            for (String pair : pairTypes(invocation, code, receiver)) {
                result.putIfAbsent(boundField(key, pair), code.id());
            }
            return;
        }
        result.putIfAbsent(key, code.id());
        if (inherited.contains(key)) {
            for (String type : fieldReceivers(invocation, code, receiver, true)) {
                result.putIfAbsent(boundField(key, type), code.id());
            }
        }
    }

    private Set<String> pairTypes(Invocation invocation, ImageBytecode.Code code, SourceValue value) {
        Set<String> pairs = new LinkedHashSet<>();
        for (var type : bytecode.types(code, value)) {
            String pair = ImageTypes.pairType(type);
            if (pair != null) {
                pairs.add(pair);
            }
        }
        if (value != null) {
            for (AbstractInsnNode origin : value.insns) {
                if (origin instanceof VarInsnNode parameter && code.method().instructions.indexOf(parameter) < 0) {
                    pairs.addAll(invocation.arguments().pairs().getOrDefault(parameter.var, Set.of()));
                }
            }
        }
        return pairs;
    }

    private Field simpleGetter(MethodInsnNode call) {
        Method getter = resolve(ImageBytecode.target(call));
        if (getter != null) {
            var instructions = Arrays.stream(classes.body(getter).instructions.toArray())
                    .filter(insn -> insn.getOpcode() >= 0 && insn.getOpcode() != CHECKCAST).toList();
            if (instructions.size() == 3 && instructions.get(0) instanceof VarInsnNode load
                    && load.getOpcode() == ALOAD && load.var == 0
                    && instructions.get(1) instanceof FieldInsnNode field && field.getOpcode() == GETFIELD
                    && instructions.get(2).getOpcode() >= IRETURN && instructions.get(2).getOpcode() <= ARETURN) {
                return classes.resolve(new Field(field.owner, field.name, field.desc));
            }
        }
        return null;
    }

    private static String pairField(String member) {
        return "com.starrocks.common.Pair#" + member;
    }

    private void inspect(Scope scope, Property property, Accesses writes, Accesses reads,
                         Set<Class<?>> variants, Set<Invocation> readers, List<Evidence> covered, List<Issue> issues) {
        Field field = property.field();
        String key = property.pairType().isEmpty() ? ImageFieldRules.key(field)
                : boundField(ImageFieldRules.key(field), property.pairType());
        String fieldKey = inherited.contains(key) && variants.contains(property.concrete())
                ? boundField(key, Type.getInternalName(property.concrete())) : key;

        Method write = writes.sites().get(fieldKey);
        Method read = reads.sites().get(fieldKey);
        String reason = null;
        var rule = ImageFieldRules.forField(field);
        Field constant = ImageFieldRules.reconstructedConstant(property);
        if (rule != null) {
            reason = rule.reason();
            write = rule.evidence(writes.sites());
            read = rule.evidence(reads.sites());
        } else if (read == null && constant != null) {
            read = reconstructedConstant(property, constant, readers);
            if (read != null) {
                reason = "The V3 constructor restores the invariant " + constant;
            }
        } else if (write != null && read != null && !sameSlots(
                writes.directSlots().getOrDefault(fieldKey, Set.of()), reads.directSlots().getOrDefault(fieldKey, Set.of()))) {
            issues.add(issue(Code.UNRESOLVED, scope, property, "V3 read and write evidence refer to different protobuf slots. "
                    + "Write " + writes.directSlots().get(fieldKey) + " read " + reads.directSlots().get(fieldKey)));
            return;
        }
        if (write == null) {
            issues.add(issue(Code.MISSING_ENCODE, scope, property, "V3 saving does not read the V2 field"));
        }
        if (read == null) {
            issues.add(issue(Code.MISSING_DECODE, scope, property, "V3 recovery does not update the V2 field"));
        }
        if (write != null && read != null) {
            covered.add(new Evidence(field.toString(), concreteType(property), property.jsonName(),
                    write.toString(), read.toString(), reason));
        }
    }

    private void inspectStringFields(Scope scope, Set<String> stringFields, Accesses writes, Accesses reads,
                                     List<Evidence> covered, List<Issue> issues) {
        String manager = scope.manager().getName();
        for (String field : stringFields) {
            // A section entry alone does not establish that the value reached a protobuf field.
            List<String> slots = writes.directSlots().getOrDefault(field, Set.of()).stream()
                    .filter(writes.sites()::containsKey).toList();
            if (slots.isEmpty()) {
                issues.add(new Issue(Code.MISSING_ENCODE, scope.name(), manager, field,
                        "V3 saving has no protobuf field for the V2 writeString payload"));
                continue;
            }
            String slot = slots.stream().filter(reads.sites()::containsKey).findFirst().orElse(null);
            if (slot == null) {
                issues.add(new Issue(Code.MISSING_DECODE, scope.name(), manager, field,
                        "V3 loading does not read the protobuf field written for the V2 writeString payload"));
            } else {
                covered.add(new Evidence(field, manager, null, writes.sites().get(slot).toString(),
                        reads.sites().get(slot).toString(), "V2 writeString"));
            }
        }
    }

    private Method reconstructedConstant(Property property, Field constant, Set<Invocation> readers) {
        String concrete = Type.getInternalName(property.concrete());
        for (Invocation invocation : readers) {
            Method constructor = invocation.method();
            if (!concrete.equals(invocation.receiver()) || !constructor.owner().equals(concrete)
                    || !constructor.name().equals("<init>") || invocation.arguments().proto().isEmpty()) {
                continue;
            }
            var code = bytecode.code(constructor);
            for (AbstractInsnNode instruction : code.liveInstructions()) {
                if (!(instruction instanceof MethodInsnNode call) || call.getOpcode() != INVOKESPECIAL
                        || !call.name.equals("<init>") || !call.owner.equals(property.field().owner())) {
                    continue;
                }
                var body = bytecode.code(ImageBytecode.target(call));
                Type[] parameters = Type.getArgumentTypes(call.desc);
                for (int i = 0, local = 1; i < parameters.length; local += parameters[i++].getSize()) {
                    SourceValue source = code.operand(call, parameters.length - 1 - i);
                    if (source == null || source.insns.size() != 1
                            || !(source.insns.iterator().next() instanceof FieldInsnNode value) || value.getOpcode() != GETSTATIC
                            || !constant.equals(new Field(value.owner, value.name, value.desc))) {
                        continue;
                    }
                    int parameter = local;
                    for (AbstractInsnNode insn : body.liveInstructions()) {
                        if (insn instanceof FieldInsnNode put && put.getOpcode() == PUTFIELD
                                && property.field().equals(new Field(put.owner, put.name, put.desc))) {
                            SourceValue stored = body.operand(put, 0);
                            if (stored != null && stored.insns.stream().anyMatch(origin -> origin instanceof VarInsnNode variable
                                    && body.method().instructions.indexOf(origin) < 0 && variable.var == parameter)) {
                                return constructor;
                            }
                        }
                    }
                }
            }
        }
        return null;
    }

    private static boolean sameSlots(Set<String> writes, Set<String> reads) {
        if (!java.util.Collections.disjoint(writes, reads)) {
            return true;
        }
        return writes.stream().anyMatch(slot -> reads.contains(slot.substring(0, slot.indexOf('#')) + "#<entry>"));
    }

    private static Issue issue(Code code, Scope scope, Property field, String detail) {
        return new Issue(code, scope.name(), field == null ? null : concreteType(field),
                field == null ? null : field.field().toString(), detail);
    }

    private static String concreteType(Property property) {
        return property.pairType().isEmpty() ? property.concrete().getName() : property.pairType();
    }
}
