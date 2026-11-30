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

import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.coverage.ClassFiles.Field;
import com.starrocks.persist.image.coverage.ClassFiles.Method;
import com.starrocks.persist.image.coverage.ClassFiles.Unresolved;
import com.starrocks.persist.image.coverage.CoverageVerifier.Code;
import com.starrocks.persist.image.coverage.CoverageVerifier.Issue;
import com.starrocks.persist.image.coverage.CoverageVerifier.Scope;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.IntInsnNode;
import org.objectweb.asm.tree.InvokeDynamicInsnNode;
import org.objectweb.asm.tree.JumpInsnNode;
import org.objectweb.asm.tree.LookupSwitchInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.MethodNode;
import org.objectweb.asm.tree.TableSwitchInsnNode;
import org.objectweb.asm.tree.TypeInsnNode;
import org.objectweb.asm.tree.VarInsnNode;
import org.objectweb.asm.tree.analysis.Analyzer;
import org.objectweb.asm.tree.analysis.AnalyzerException;
import org.objectweb.asm.tree.analysis.Frame;
import org.objectweb.asm.tree.analysis.SourceInterpreter;
import org.objectweb.asm.tree.analysis.SourceValue;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

final class ImageDispatch implements Opcodes {
    private static final String GLOBAL = "com/starrocks/server/GlobalStateMgr";
    static final String IMAGE_PACKAGE = "com/starrocks/persist/image/";
    static final String V2_BLOCK_WRITER = "com/starrocks/persist/metablock/SRMetaBlockWriter";
    static final String V3_WRITER = IMAGE_PACKAGE + "ImageWriterV3";
    static final String PAIR = "com/starrocks/common/Pair";
    private static final String IMAGE_MODULE = IMAGE_PACKAGE + "ImageModule";
    static final Type V2_WRITER = Type.getObjectType("com/starrocks/persist/ImageWriter");
    static final Type RAW_OUTPUT = Type.getObjectType("java/io/DataOutputStream");
    private static final Method V2 = new Method(GLOBAL, "saveImage", '(' + V2_WRITER.getDescriptor() + "Ljava/io/File;)V");
    private static final Method V2_HEADER = new Method(GLOBAL, "saveHeader", '(' + RAW_OUTPUT.getDescriptor() + ")V");
    private static final Method MODULES = new Method(GLOBAL, "getImageV3Modules", "()Ljava/util/List;");
    private static final Method SAVE_V3 = new Method(GLOBAL, "saveImageV3", "(Ljava/io/File;J)V");
    private static final Method LOAD_IMAGE = new Method(GLOBAL, "loadImage", "()V");
    private static final String SAVE_DESCRIPTOR = "(L" + V3_WRITER + ";)V";

    // Identity is relative to the same GlobalStateMgr instance. Two fields of the same
    // manager type must never share a codec merely because their method signatures match.
    private record Receiver(List<Field> fields) {
        Receiver field(Field field) {
            List<Field> path = new ArrayList<>(fields);
            path.add(field);
            return new Receiver(List.copyOf(path));
        }

        String name(String root) {
            return root.replace('/', '.') + (fields.isEmpty() ? "" : "#"
                    + fields.stream().map(Field::name).collect(Collectors.joining(".")));
        }
    }

    record Module(Method save, Method loaderFactory, List<Loader> inlineLoaders) {
    }

    record Loader(SectionId section, Method callback, String receiver, List<Field> enclosingFields) {
        Loader(SectionId section, Method callback, String receiver) {
            this(section, callback, receiver, List.of());
        }

        Loader(SectionId section, Method callback) {
            this(section, callback, callback.owner());
        }
    }

    record Discovery(int v2Entries, List<Scope> scopes, List<Issue> issues, boolean runtimeRegistry) {
    }

    private record V2Call(Receiver receiver, Method method, String site) {
    }

    private record Inputs(Map<Integer, Receiver> receivers, Map<Integer, Type> writers) {
    }

    private record Implementations(Set<String> types, boolean complete) {
    }

    private final ClassFiles classes;
    private final ImageTypes types;
    private final Map<Method, Flow> flows = new HashMap<>();
    private final Map<Field, Implementations> fieldImplementations = new HashMap<>();

    ImageDispatch(ClassFiles classes) {
        this(classes, new ImageTypes(classes, new ImageBytecode(classes)));
    }

    ImageDispatch(ClassFiles classes, ImageTypes types) {
        this.classes = classes;
        this.types = types;
    }

    Discovery discover() {
        // The metadata codec changes land before their checkpoint and startup integration.
        boolean integrated = classes.node(GLOBAL).methods.stream()
                .anyMatch(method -> method.name.equals(MODULES.name()) || method.name.equals(SAVE_V3.name()));
        return discover(V2, integrated ? MODULES : null, integrated);
    }

    Discovery discover(Method save, Method registry) {
        return discover(save, registry, false);
    }

    private Discovery discover(Method save, Method registry, boolean checkConsumers) {
        List<Issue> issues = new ArrayList<>();
        Set<V2Call> saves = new LinkedHashSet<>();
        String root = save.owner();
        var inputs = new Inputs(Map.of(0, new Receiver(List.of())), Map.of(1, V2_WRITER));
        try {
            findV2(save, inputs, new HashSet<>(), saves, issues);
        } catch (Unresolved e) {
            issues.add(issue(Code.UNKNOWN_IMAGE_DISPATCH, root.replace('/', '.'), e.getMessage()));
        }
        if (saves.isEmpty()) {
            issues.add(issue(Code.UNKNOWN_IMAGE_ROOT_TYPE, root.replace('/', '.'), "No V2 image writer calls in " + save));
        }
        Map<Receiver, Module> modules = Map.of();
        boolean registryComplete = registry == null;
        if (registry != null) {
            try {
                modules = findV3(registry);
                if (checkConsumers) {
                    validateV3Consumers();
                }
                registryComplete = true;
            } catch (Unresolved e) {
                issues.add(issue(Code.UNKNOWN_IMAGE_DISPATCH, root.replace('/', '.'), e.getMessage()));
            }
        }

        List<Scope> scopes = new ArrayList<>();
        for (V2Call call : saves) {
            if (registry == null && V2_HEADER.equals(call.method())) {
                // The V3 global image header is part of checkpoint integration.
                continue;
            }
            String name = call.receiver().name(root) + "::" + call.method().name();
            Implementations implementations = implementations(call.receiver(), root);
            if (!implementations.complete()) {
                issues.add(issue(Code.UNRESOLVED, name, "Cannot enumerate all runtime receiver types for " + call.site()));
            }
            for (String type : implementations.types().stream().sorted().toList()) {
                if (implementations.types().size() > 1) {
                    name = call.receiver().name(root) + "::" + call.method().name() + "[" + type.replace('/', '.') + "]";
                }
                Module module = null;
                try {
                    module = registry == null ? findCodec(type) : modules.get(call.receiver());
                    if (module == null) {
                        Method saveV2 = classes.resolve(new Method(type, call.method().name(), call.method().descriptor()));
                        boolean empty = Arrays.stream(classes.body(saveV2).instructions.toArray())
                                .noneMatch(insn -> insn.getOpcode() >= 0 && insn.getOpcode() != RETURN);
                        if (empty) {
                            continue;
                        }
                        issues.add(issue(registryComplete ? Code.MISSING_CODEC : Code.UNKNOWN_IMAGE_DISPATCH, name,
                                "No V3 saver and loader for the receiver of " + call.site()));
                    }
                } catch (Unresolved e) {
                    issues.add(issue(Code.UNKNOWN_IMAGE_DISPATCH, name, e.getMessage()));
                }
                scopes.add(new Scope(name, classes.javaClass(type), call.method(), module, call.site()));
            }
        }
        return new Discovery(saves.size(), List.copyOf(scopes), List.copyOf(issues), registry != null);
    }

    private Module findCodec(String type) {
        Method save = classes.findMethod(new Method(type, "save", SAVE_DESCRIPTOR));
        if (save == null) {
            return null;
        }
        Method factory = classes.findMethod(new Method(type, "getImageV3Loaders", "()Ljava/util/List;"));
        if (factory != null) {
            return new Module(save, factory, List.of());
        }
        Method load = classes.findMethod(new Method(type, "load", "(L" + IMAGE_PACKAGE + "SectionReader;)V"));
        if (load == null) {
            return null;
        }
        Flow flow = code(save);
        Set<SectionId> sections = new LinkedHashSet<>();
        for (MethodInsnNode call : flow.calls()) {
            if (call.owner.equals(V3_WRITER) && call.name.equals("beginSection")) {
                if (!(flow.origin(call, 0) instanceof FieldInsnNode constant) || constant.getOpcode() != GETSTATIC) {
                    throw new Unresolved("Cannot identify the V3 section for " + save);
                }
                sections.add(sectionId(constant));
            }
        }
        if (sections.size() != 1) {
            throw new Unresolved("Expected one V3 section with a direct loader for " + save);
        }
        return new Module(save, null, List.of(new Loader(sections.iterator().next(), load, type)));
    }

    private void findV2(Method method, Inputs inputs, Set<Method> active, Set<V2Call> saves, List<Issue> issues) {
        if (!active.add(method)) {
            throw new Unresolved("Recursive V2 image dispatcher " + method);
        }
        try {
            Flow flow = code(method);
            for (MethodInsnNode call : flow.calls()) {
                String site = method + ":" + flow.line(call);
                try {
                    findV2Call(flow, call, inputs, active, saves, issues, site);
                } catch (Unresolved e) {
                    issues.add(issue(Code.UNKNOWN_IMAGE_DISPATCH, method.toString(), site + ": " + e.getMessage()));
                }
            }
            // A writer that escapes the dispatcher could be used without any direct save call.
            for (int index = 0; index < flow.instructions().length; index++) {
                AbstractInsnNode insn = flow.instructions()[index];
                if (flow.frames()[index] == null) {
                    continue;
                }
                int operands = switch (insn.getOpcode()) {
                    case PUTFIELD, PUTSTATIC, AASTORE, ARETURN -> 1;
                    case INVOKEDYNAMIC -> Type.getArgumentTypes(((InvokeDynamicInsnNode) insn).desc).length;
                    default -> 0;
                };
                for (int pos = 0; pos < operands; pos++) {
                    if (writer(flow, flow.stack(insn, pos), inputs) != null) {
                        issues.add(issue(Code.UNKNOWN_IMAGE_DISPATCH, method.toString(),
                                "V2 image writer escapes dispatch at line " + flow.line(insn)));
                    }
                }
            }
        } finally {
            active.remove(method);
        }
    }

    private void findV2Call(Flow flow, MethodInsnNode call, Inputs inputs, Set<Method> active,
                            Set<V2Call> saves, List<Issue> issues, String site) {
        Type[] arguments = Type.getArgumentTypes(call.desc);
        boolean isStatic = call.getOpcode() == INVOKESTATIC;
        SourceValue receiverValue = isStatic ? null : flow.stack(call, arguments.length);
        Type ioReceiver = writer(flow, receiverValue, inputs);
        if (ioReceiver != null && !writerPlumbing(call, ioReceiver)) {
            throw new Unresolved("Direct writer call in dispatcher requires analysis: " + target(call));
        }
        Map<Integer, Type> writers = new HashMap<>();
        for (int i = 0, local = isStatic ? 0 : 1; i < arguments.length; local += arguments[i++].getSize()) {
            SourceValue argument = flow.stack(call, arguments.length - 1 - i);
            Type type = writer(flow, argument, inputs);
            if (type != null) {
                writers.put(local, type);
            } else if (arguments[i].equals(V2_WRITER)) {
                throw new Unresolved("Unbound V2 image writer passed to " + target(call));
            }
        }
        if (writers.isEmpty()) {
            return;
        }
        Receiver receiver = isStatic ? null : receiver(flow, receiverValue, inputs.receivers());
        Method method = target(call);
        if (receiver != null && arguments.length == 1 && arguments[0].equals(writers.get(1))
                && Type.getReturnType(call.desc).equals(Type.VOID_TYPE)
                && (!receiver.fields().isEmpty() || arguments[0].equals(RAW_OUTPUT))) {
            saves.add(new V2Call(receiver, method, site));
            return;
        }
        if (!call.owner.startsWith("com/starrocks/") || !Type.getReturnType(call.desc).equals(Type.VOID_TYPE)) {
            throw new Unresolved("Unknown dispatch path for V2 image writer: " + method);
        }
        Map<Integer, Receiver> receiverBindings = new HashMap<>();
        if (receiver != null) {
            receiverBindings.put(0, receiver);
        }
        for (int i = 0, local = isStatic ? 0 : 1; i < arguments.length; local += arguments[i++].getSize()) {
            if (!writers.containsKey(local) && arguments[i].getSort() == Type.OBJECT) {
                SourceValue argument = flow.stack(call, arguments.length - 1 - i);
                try {
                    receiverBindings.put(local, receiver(flow, argument, inputs.receivers()));
                } catch (Unresolved ignored) {
                    // Only arguments later used as module receivers need an identity.
                }
            }
        }
        findV2(classes.resolve(method), new Inputs(receiverBindings, writers), active, saves, issues);
    }

    private static boolean writerPlumbing(MethodInsnNode call, Type receiver) {
        if (receiver.equals(RAW_OUTPUT)) {
            return call.owner.equals(RAW_OUTPUT.getInternalName()) && call.name.equals("flush") && call.desc.equals("()V");
        }
        return call.owner.equals(V2_WRITER.getInternalName()) && Set.of("getDataOutputStream()Ljava/io/DataOutputStream;",
                "setOutputStream(Ljava/io/OutputStream;)V", "saveChecksum()V").contains(call.name + call.desc);
    }

    private Type writer(Flow flow, SourceValue source, Inputs inputs) {
        if (source == null) {
            return null;
        }
        Type result = null;
        for (AbstractInsnNode origin : source.insns) {
            Type type = writerOrigin(flow, origin, inputs);
            if (type != null) {
                if ((result != null && !result.equals(type)) || source.insns.size() != 1) {
                    throw new Unresolved("Ambiguous V2 image writer origin");
                }
                result = type;
            }
        }
        return result;
    }

    private Type writerOrigin(Flow flow, AbstractInsnNode origin, Inputs inputs) {
        if (origin instanceof VarInsnNode parameter && origin.getPrevious() == null && origin.getNext() == null) {
            return inputs.writers().get(parameter.var);
        }
        if (origin instanceof MethodInsnNode call && call.owner.equals(V2_WRITER.getInternalName())
                && call.name.equals("getDataOutputStream") && call.desc.equals("()Ljava/io/DataOutputStream;")
                && V2_WRITER.equals(writer(flow, flow.stack(call, 0), inputs))) {
            return RAW_OUTPUT;
        }
        if (origin != null && origin.getOpcode() == CHECKCAST) {
            return writer(flow, flow.stack(origin, 0), inputs);
        }
        return null;
    }

    private Map<Receiver, Module> findV3(Method registry) {
        Flow flow = code(registry);
        Map<Receiver, Module> registered = new LinkedHashMap<>();
        var root = Map.of(0, new Receiver(List.of()));
        for (AbstractInsnNode allocation : flow.list(flow.returned())) {
            if (!(allocation instanceof TypeInsnNode allocationType) || allocation.getOpcode() != NEW) {
                throw new Unresolved("Cannot resolve ImageModule in the returned list of " + registry);
            }
            String constructorType = "(L" + allocationType.desc + "$Saver;Ljava/util/List;)V";
            List<MethodInsnNode> constructors = flow.calls().stream()
                    .filter(call -> call.owner.equals(allocationType.desc) && call.name.equals("<init>")
                            && call.desc.equals(constructorType) && flow.origin(call, 2) == allocation).toList();
            if (constructors.size() != 1) {
                throw new Unresolved("Cannot identify the constructor of a registered ImageModule in " + registry);
            }
            MethodInsnNode constructor = constructors.get(0);
            AbstractInsnNode saver = flow.origin(constructor, 1);
            Handle target = callback(saver);
            Receiver owner = callbackReceiver(flow, saver, root);
            Method save = new Method(target);
            if (!save.descriptor().equals(SAVE_DESCRIPTOR)) {
                throw new Unresolved("Unknown V3 saver signature " + save);
            }

            AbstractInsnNode loader = flow.origin(constructor, 0);
            Module module;
            if (loader instanceof MethodInsnNode factory && factory.desc.equals("()Ljava/util/List;")
                    && factory.getOpcode() != INVOKESTATIC && !factory.owner.equals("java/util/List")) {
                if (!owner.equals(receiver(flow, flow.stack(factory, 0), root))) {
                    throw new Unresolved("V3 loader factory belongs to another receiver: " + target(factory));
                }
                module = new Module(save, target(factory), List.of());
            } else {
                List<Loader> loaders = new ArrayList<>();
                for (AbstractInsnNode pair : flow.list(loader)) {
                    if (!(pair instanceof MethodInsnNode create) || !create.owner.equals(PAIR)
                            || !create.name.equals("create") || !(flow.origin(create, 1) instanceof FieldInsnNode section)
                            || section.getOpcode() != GETSTATIC) {
                        throw new Unresolved("Unknown inline V3 section registration for " + save);
                    }
                    AbstractInsnNode code = flow.origin(create, 0);
                    if (!owner.equals(callbackReceiver(flow, code, root))) {
                        throw new Unresolved("Inline V3 loader belongs to another receiver: " + save);
                    }
                    loaders.add(new Loader(sectionId(section), new Method(callback(code))));
                }
                if (loaders.isEmpty()) {
                    throw new Unresolved("V3 module has no registered loaders: " + save);
                }
                module = new Module(save, null, List.copyOf(loaders));
            }
            if (registered.putIfAbsent(owner, module) != null) {
                throw new Unresolved("Multiple V3 registry entries for " + owner.name(registry.owner()));
            }
        }
        return registered;
    }

    private static Handle callback(AbstractInsnNode insn) {
        if (insn instanceof InvokeDynamicInsnNode indy && indy.bsm.getOwner().equals("java/lang/invoke/LambdaMetafactory")
                && indy.bsmArgs.length >= 2 && indy.bsmArgs[1] instanceof Handle handle
                && Set.of(H_INVOKEVIRTUAL, H_INVOKEINTERFACE, H_INVOKESPECIAL).contains(handle.getTag())
                && Type.getArgumentTypes(indy.desc).length == 1) {
            return handle;
        }
        throw new Unresolved("Expected an instance-bound image callback");
    }

    List<Loader> loaders(Method factory) {
        List<Loader> loaders = new ArrayList<>();
        collectLoaders(classes.resolve(factory), factory.owner(), loaders, new HashSet<>());
        return loaders;
    }

    private void collectLoaders(Method method, String receiver, List<Loader> loaders, Set<Method> active) {
        if (!active.add(method)) {
            throw new Unresolved("Recursive V3 section loader factory " + method);
        }
        Flow flow = code(method);
        collectLoaderList(flow, flow.returned(), receiver, loaders, active);
        active.remove(method);
    }

    private void collectLoaderList(Flow flow, AbstractInsnNode value, String receiver,
                                   List<Loader> loaders, Set<Method> active) {
        if (value instanceof MethodInsnNode call) {
            if (call.owner.equals("java/util/List") && call.name.equals("of")) {
                for (AbstractInsnNode member : flow.list(call)) {
                    loaders.add(sectionLoader(flow, member, receiver));
                }
            } else if (call.owner.startsWith("com/starrocks/")) {
                String owner = dispatchOwner(flow, call, receiver);
                AbstractInsnNode targetReceiver = call.getOpcode() == INVOKESTATIC ? null
                        : flow.origin(call, Type.getArgumentTypes(call.desc).length);
                int firstLoader = loaders.size();
                collectLoaders(classes.resolve(new Method(owner, call.name, call.desc)),
                        isParameter(flow, targetReceiver, 0) ? receiver : owner, loaders, active);
                if (targetReceiver instanceof FieldInsnNode read && read.getOpcode() == GETFIELD) {
                    Field field = classes.resolve(new Field(read.owner, read.name, read.desc));
                    for (int index = firstLoader; index < loaders.size(); index++) {
                        Loader loader = loaders.get(index);
                        List<Field> enclosing = new ArrayList<>(loader.enclosingFields());
                        enclosing.add(field);
                        loaders.set(index, new Loader(loader.section(), loader.callback(), loader.receiver(),
                                List.copyOf(enclosing)));
                    }
                }
            } else {
                throw new Unresolved("Unknown V3 section loader list factory " + target(call));
            }
            return;
        }
        if (!(value instanceof TypeInsnNode allocation) || allocation.getOpcode() != NEW
                || !allocation.desc.equals("java/util/ArrayList")) {
            throw new Unresolved("Cannot identify the returned V3 section loader list in " + flow.body().name);
        }
        // A loader factory can extend a list returned by another factory.
        for (MethodInsnNode mutation : flow.calls()) {
            int arguments = Type.getArgumentTypes(mutation.desc).length;
            if (mutation.getOpcode() == INVOKESTATIC || flow.origin(mutation, arguments) != allocation) {
                continue;
            }
            switch (mutation.name + mutation.desc) {
                case "<init>()V" -> {
                }
                case "<init>(Ljava/util/Collection;)V", "addAll(Ljava/util/Collection;)Z" ->
                        collectLoaderList(flow, flow.origin(mutation, 0), receiver, loaders, active);
                case "add(Ljava/lang/Object;)Z" -> loaders.add(sectionLoader(flow, flow.origin(mutation, 0), receiver));
                default -> throw new Unresolved("Unsupported mutation of a returned loader list: " + target(mutation));
            }
        }
    }

    private Loader sectionLoader(Flow flow, AbstractInsnNode member, String receiver) {
        if (member instanceof MethodInsnNode pair && pair.owner.equals(PAIR) && pair.name.equals("create")
                && flow.origin(pair, 1) instanceof FieldInsnNode section && section.getOpcode() == GETSTATIC
                && Type.getType(section.desc).getSort() == Type.OBJECT) {
            return sectionCallback(sectionId(section), flow, flow.origin(pair, 0), receiver);
        }
        throw new Unresolved("Cannot identify a section ID and callback in " + flow.body().name);
    }

    SectionId sectionId(FieldInsnNode constant) {
        Field idField = classes.resolve(new Field(constant.owner, constant.name, constant.desc));
        Class<?> owner = classes.javaClass(idField.owner());
        try {
            var field = owner.getField(idField.name());
            if (Modifier.isStatic(field.getModifiers()) && Modifier.isFinal(field.getModifiers())
                    && SectionId.class.isAssignableFrom(field.getType()) && field.get(null) instanceof SectionId id) {
                return id;
            }
        } catch (ReflectiveOperationException e) {
            throw new Unresolved("Cannot read V3 section ID " + constant.owner + '#' + constant.name);
        }
        throw new Unresolved("Expected a V3 section ID constant at " + constant.owner + '#' + constant.name);
    }

    private Loader sectionCallback(SectionId section, Flow flow, AbstractInsnNode value, String receiver) {
        if (value instanceof InvokeDynamicInsnNode lambda && ImageBytecode.callback(lambda) != null) {
            Handle handle = (Handle) lambda.bsmArgs[1];
            int captures = Type.getArgumentTypes(lambda.desc).length;
            Method declared = classes.resolve(new Method(handle));
            if (handle.getTag() == H_INVOKESTATIC) {
                return new Loader(section, declared, null);
            }
            if (captures == 0 || !isParameter(flow, flow.origin(lambda, captures - 1), 0)) {
                return new Loader(section, declared);
            }
            boolean virtual = handle.getTag() == H_INVOKEVIRTUAL || handle.getTag() == H_INVOKEINTERFACE;
            Method target = virtual && (classes.body(declared).access & ACC_PRIVATE) == 0
                    ? classes.resolve(new Method(receiver, handle.getName(), handle.getDesc())) : declared;
            return new Loader(section, target, receiver);
        }
        // A registered wrapper must actually invoke the delegate in its returned callback.
        if (value instanceof MethodInsnNode wrapper && wrapper.owner.startsWith("com/starrocks/")) {
            Flow body = code(classes.resolve(new Method(dispatchOwner(flow, wrapper, receiver), wrapper.name, wrapper.desc)));
            if (body.returned() instanceof InvokeDynamicInsnNode lambda && ImageBytecode.callback(lambda) != null) {
                Method callback = ImageBytecode.callback(lambda);
                Flow load = code(callback);
                int captureLocal = 0;
                Type[] captures = Type.getArgumentTypes(lambda.desc);
                for (int i = 0; i < captures.length; captureLocal += captures[i++].getSize()) {
                    final int local = captureLocal;
                    if (load.calls().stream().anyMatch(call -> call.owner.equals(IMAGE_PACKAGE + "SectionLoader")
                            && call.name.equals("load") && isParameter(load, load.origin(call, 1), local))
                            && body.origin(lambda, captures.length - 1 - i) instanceof VarInsnNode parameter) {
                        int first = wrapper.getOpcode() == INVOKESTATIC ? 0 : 1;
                        Type[] arguments = Type.getArgumentTypes(wrapper.desc);
                        for (int arg = 0, slot = first; arg < arguments.length; slot += arguments[arg++].getSize()) {
                            if (isParameter(body, parameter, slot)) {
                                return sectionCallback(section, flow, flow.origin(wrapper, arguments.length - 1 - arg), receiver);
                            }
                        }
                    }
                }
            }
        }
        throw new Unresolved("Cannot resolve the registered loader callback in " + flow.body().name);
    }

    private static String dispatchOwner(Flow flow, MethodInsnNode call, String receiver) {
        return (call.getOpcode() == INVOKEVIRTUAL || call.getOpcode() == INVOKEINTERFACE)
                && isParameter(flow, flow.origin(call, Type.getArgumentTypes(call.desc).length), 0)
                ? receiver : call.owner;
    }

    private static boolean isParameter(Flow flow, AbstractInsnNode value, int local) {
        return value instanceof VarInsnNode parameter && parameter.var == local
                && flow.body().instructions.indexOf(parameter) < 0;
    }

    private Receiver callbackReceiver(Flow flow, AbstractInsnNode call, Map<Integer, Receiver> roots) {
        callback(call);
        return receiver(flow, flow.stack(call, 0), roots);
    }

    private Receiver receiver(Flow flow, SourceValue source, Map<Integer, Receiver> roots) {
        AbstractInsnNode origin = sole(source);
        if (origin instanceof VarInsnNode parameter && origin.getPrevious() == null && origin.getNext() == null
                && roots.containsKey(parameter.var)) {
            return roots.get(parameter.var);
        }
        if (origin instanceof FieldInsnNode read && read.getOpcode() == GETFIELD) {
            return receiver(flow, flow.stack(read, 0), roots)
                    .field(classes.resolve(new Field(read.owner, read.name, read.desc)));
        }
        if (origin instanceof MethodInsnNode getter && getter.getOpcode() != INVOKESTATIC
                && Type.getArgumentTypes(getter.desc).length == 0) {
            Receiver base = receiver(flow, flow.stack(getter, 0), roots);
            Implementations concrete = implementations(base, getter.owner);
            if (!concrete.complete()) {
                throw new Unresolved("Cannot resolve all implementations of getter " + target(getter));
            }
            Set<Field> fields = new HashSet<>();
            for (String type : concrete.types()) {
                fields.add(getterField(classes.resolve(new Method(type, getter.name, getter.desc))));
            }
            if (fields.size() == 1) {
                return base.field(fields.iterator().next());
            }
        }
        throw new Unresolved("Cannot establish the receiver path from the image dispatcher");
    }

    private Field getterField(Method getter) {
        List<AbstractInsnNode> code = Arrays.stream(classes.body(getter).instructions.toArray())
                .filter(insn -> insn.getOpcode() >= 0).toList();
        if (code.size() == 3 && code.get(0) instanceof VarInsnNode load && load.getOpcode() == ALOAD && load.var == 0
                && code.get(1) instanceof FieldInsnNode read && read.getOpcode() == GETFIELD
                && code.get(2).getOpcode() == ARETURN) {
            return classes.resolve(new Field(read.owner, read.name, read.desc));
        }
        throw new Unresolved("Image receiver getter is not a field accessor: " + getter);
    }

    private Implementations implementations(Receiver receiver, String root) {
        Set<String> types = Set.of(root);
        boolean complete = true;
        for (Field field : receiver.fields()) {
            // A getter returning a field is represented by its declaring field. If the
            // receiver itself is dynamic, coverage below it still needs a concrete binding.
            Implementations result = fieldImplementations.computeIfAbsent(field, this::implementations);
            types = result.types();
            complete &= result.complete();
        }
        return new Implementations(types, complete);
    }

    private Implementations implementations(Field field) {
        String declared = Type.getType(field.descriptor()).getInternalName();
        Class<?> base = classes.javaClass(declared);
        if (Modifier.isFinal(base.getModifiers())) {
            return new Implementations(Set.of(declared), true);
        }

        Set<String> types = new LinkedHashSet<>();
        boolean complete = (classes.field(field).access & ACC_PRIVATE) != 0;
        for (MethodNode body : classes.node(field.owner()).methods) {
            if (Arrays.stream(body.instructions.toArray()).noneMatch(insn -> assignment(insn, field))) {
                continue;
            }
            Flow method = code(new Method(field.owner(), body.name, body.desc));
            for (AbstractInsnNode insn : method.instructions()) {
                if (!assignment(insn, field) || method.frames()[body.instructions.indexOf(insn)] == null) {
                    continue;
                }
                SourceValue value = method.stack(insn, 0);
                if (value == null || value.insns.isEmpty()) {
                    complete = false;
                    continue;
                }
                for (AbstractInsnNode source : value.insns) {
                    if (source instanceof TypeInsnNode allocation && source.getOpcode() == NEW) {
                        types.add(allocation.desc);
                    } else if (source.getOpcode() != ACONST_NULL) {
                        complete = false;
                    }
                }
            }
        }
        if (!complete || types.isEmpty()) {
            types.addAll(this.types.implementations(declared));
        }
        return new Implementations(types, !types.isEmpty());
    }

    private static boolean assignment(AbstractInsnNode insn, Field field) {
        return insn instanceof FieldInsnNode write && write.getOpcode() == PUTFIELD && write.name.equals(field.name())
                && write.owner.equals(field.owner()) && write.desc.equals(field.descriptor());
    }

    private void validateV3Consumers() {
        Flow save = code(SAVE_V3);
        Method sink = new Method(IMAGE_MODULE + "$Saver", "save", SAVE_DESCRIPTOR);
        if (save.calls().stream().noneMatch(call ->
                target(call).equals(sink) && save.moduleMember(save.origin(call, 1), "saver"))) {
            throw new Unresolved("V3 save dispatch does not call the registered saver");
        }
        Flow load = code(LOAD_IMAGE);
        Method imageLoad = new Method(IMAGE_PACKAGE + "ImageReaderV3", "load", "(Ljava/util/List;)V");
        boolean loads = load.calls().stream().filter(call -> target(call).equals(imageLoad)).anyMatch(reader -> {
            AbstractInsnNode list = load.origin(reader, 0);
            return list != null && load.calls().stream().anyMatch(call -> call.name.equals("addAll")
                    && call.desc.equals("(Ljava/util/Collection;)Z") && load.origin(call, 1) == list
                    && load.moduleMember(load.origin(call, 0), "loaders")
                    && load.body().instructions.indexOf(call) < load.body().instructions.indexOf(reader));
        });
        if (!loads) {
            throw new Unresolved("V3 load dispatch does not pass the registered section loaders to the reader");
        }
    }

    private Flow code(Method method) {
        return flows.computeIfAbsent(method, this::analyze);
    }

    private Flow analyze(Method method) {
        MethodNode body = classes.body(method);
        SourceInterpreter interpreter = new SourceInterpreter(ASM7) {
            @Override
            public SourceValue newParameterValue(boolean instance, int local, Type type) {
                return new SourceValue(type.getSize(), new VarInsnNode(ALOAD, local));
            }

            @Override
            public SourceValue copyOperation(AbstractInsnNode insn, SourceValue value) {
                return value;
            }
        };
        try {
            return new Flow(body, body.instructions.toArray(), new Analyzer<>(interpreter).analyze(method.owner(), body));
        } catch (AnalyzerException e) {
            throw new Unresolved("Cannot follow image dispatch " + method + ": " + e.getMessage());
        }
    }

    private static AbstractInsnNode sole(SourceValue source) {
        return source != null && source.insns.size() == 1 ? source.insns.iterator().next() : null;
    }

    private static Method target(MethodInsnNode insn) {
        return new Method(insn.owner, insn.name, insn.desc);
    }

    private static Issue issue(Code code, String scope, String detail) {
        return new Issue(code, scope, null, null, detail);
    }

    private record Flow(MethodNode body, AbstractInsnNode[] instructions, Frame<SourceValue>[] frames) {
        List<MethodInsnNode> calls() {
            return Arrays.stream(instructions).filter(MethodInsnNode.class::isInstance).map(MethodInsnNode.class::cast)
                    .filter(insn -> frames[body.instructions.indexOf(insn)] != null).toList();
        }

        SourceValue stack(AbstractInsnNode consumer, int belowTop) {
            if (consumer == null) {
                return null;
            }
            Frame<SourceValue> frame = frames[body.instructions.indexOf(consumer)];
            return frame == null || frame.getStackSize() <= belowTop ? null
                    : frame.getStack(frame.getStackSize() - 1 - belowTop);
        }

        AbstractInsnNode origin(AbstractInsnNode consumer, int belowTop) {
            return sole(stack(consumer, belowTop));
        }

        int line(AbstractInsnNode instruction) {
            for (AbstractInsnNode current = instruction; current != null; current = current.getPrevious()) {
                if (current instanceof org.objectweb.asm.tree.LineNumberNode number) {
                    return number.line;
                }
            }
            return -1;
        }

        AbstractInsnNode returned() {
            List<AbstractInsnNode> returns = Arrays.stream(instructions)
                    .filter(i -> i.getOpcode() == ARETURN && frames[body.instructions.indexOf(i)] != null).toList();
            if (returns.size() != 1) {
                throw new Unresolved("Cannot determine the returned V3 registry in " + body.name);
            }
            return origin(returns.get(0), 0);
        }

        List<AbstractInsnNode> list(AbstractInsnNode origin) {
            if (!(origin instanceof MethodInsnNode list) || !list.owner.equals("java/util/List") || !list.name.equals("of")) {
                throw new Unresolved("V3 registration is not a supported List.of expression in " + body.name);
            }
            if (!list.desc.startsWith("([Ljava/lang/Object;)")) {
                int count = Type.getArgumentTypes(list.desc).length;
                List<AbstractInsnNode> members = new ArrayList<>();
                for (int i = count - 1; i >= 0; i--) {
                    members.add(origin(list, i));
                }
                return members;
            }

            AbstractInsnNode array = origin(list, 0);
            Integer count = index(origin(array, 0));
            if (array == null || array.getOpcode() != ANEWARRAY || count == null || count < 0 || count > 512) {
                throw new Unresolved("Unbound V3 registry array in " + body.name);
            }
            AbstractInsnNode[] members = new AbstractInsnNode[count];
            for (AbstractInsnNode insn = array.getNext(); insn != list; insn = insn.getNext()) {
                if (insn == null || insn instanceof JumpInsnNode || insn instanceof LookupSwitchInsnNode
                        || insn instanceof TableSwitchInsnNode) {
                    throw new Unresolved("Conditional construction of the V3 registry array in " + body.name);
                }
                if (insn.getOpcode() == AASTORE && origin(insn, 2) == array) {
                    Integer slot = index(origin(insn, 1));
                    if (slot == null || slot < 0 || slot >= count || members[slot] != null) {
                        throw new Unresolved("Unbound or overwritten V3 registry element in " + body.name);
                    }
                    members[slot] = origin(insn, 0);
                }
            }
            if (Arrays.stream(members).anyMatch(member -> member == null)) {
                throw new Unresolved("V3 registry array is incomplete in " + body.name);
            }
            return Arrays.asList(members);
        }

        boolean moduleMember(AbstractInsnNode value, String name) {
            if (!(value instanceof MethodInsnNode member) || !member.owner.equals(IMAGE_MODULE)
                    || !member.name.equals(name)) {
                return false;
            }
            AbstractInsnNode module = origin(member, 0);
            if (module != null && module.getOpcode() == CHECKCAST) {
                module = origin(module, 0);
            }
            if (!(module instanceof MethodInsnNode next) || !next.owner.equals("java/util/Iterator")
                    || !next.name.equals("next") || !(origin(next, 0) instanceof MethodInsnNode iterator)
                    || !iterator.name.equals("iterator")) {
                return false;
            }
            return origin(iterator, 0) instanceof MethodInsnNode getModules && target(getModules).equals(MODULES)
                    && origin(getModules, 0) instanceof VarInsnNode self && self.var == 0
                    && self.getPrevious() == null && self.getNext() == null;
        }

        private static Integer index(AbstractInsnNode insn) {
            if (insn instanceof IntInsnNode immediate) {
                return immediate.operand;
            }
            if (insn != null && insn.getOpcode() >= ICONST_0 && insn.getOpcode() <= ICONST_5) {
                return insn.getOpcode() - ICONST_0;
            }
            return null;
        }
    }
}
