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

import com.starrocks.persist.image.coverage.ClassFiles.Method;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.InvokeDynamicInsnNode;
import org.objectweb.asm.tree.JumpInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.TypeInsnNode;
import org.objectweb.asm.tree.VarInsnNode;
import org.objectweb.asm.tree.analysis.SourceValue;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** Local bytecode dependencies of a returned or written codec value. */
final class CodecValues implements Opcodes {
    private static final String SECTION_WRITER = ImageDispatch.IMAGE_PACKAGE + "SectionWriter";
    static final Set<String> COLLECTION_MUTATIONS = Set.of(
            "add", "addAll", "put", "putAll", "putIfAbsent", "computeIfAbsent", "computeIfPresent", "compute",
            "merge", "replace", "replaceAll", "set", "offer", "append", "forcePut");

    private final ClassFiles classes;

    CodecValues(ClassFiles classes) {
        this.classes = classes;
    }

    static MethodInsnNode callbackConsumer(ImageBytecode.Code code, MethodInsnNode call) {
        if (call.owner.equals("java/util/stream/Collectors")) {
            for (AbstractInsnNode instruction : code.liveInstructions()) {
                if (instruction instanceof MethodInsnNode collect && collect.name.equals("collect")
                        && Type.getArgumentTypes(collect.desc).length == 1) {
                    SourceValue collector = code.operand(collect, 0);
                    if (collector != null && collector.insns.contains(call)) {
                        return collect;
                    }
                }
            }
        }
        return call;
    }

    void aggregateInputs(ImageBytecode.Code code, AbstractInsnNode consumer,
                                 Consumer<SourceValue> trace) {
        if (!aggregateValue(consumer)) {
            return;
        }
        for (AbstractInsnNode insn : aggregateWrites.computeIfAbsent(code.id(), ignored ->
                code.liveInstructions().stream().filter(CodecValues::aggregateWrite).toList())) {
            if (insn instanceof MethodInsnNode call) {
                Type[] arguments = Type.getArgumentTypes(call.desc);
                SourceValue receiver = code.operand(call, arguments.length);
                if (receiver == null || !receiver.insns.contains(consumer)) {
                    continue;
                }
                boolean capacity = call.name.equals("<init>") && call.owner.startsWith("java/util/")
                        && (Collection.class.isAssignableFrom(classes.javaClass(call.owner))
                            || Map.class.isAssignableFrom(classes.javaClass(call.owner)));
                for (int i = 0; i < arguments.length; i++) {
                    if (!capacity || arguments[i].getSort() == Type.OBJECT || arguments[i].getSort() == Type.ARRAY) {
                        trace.accept(code.operand(call, arguments.length - 1 - i));
                    }
                }
            } else {
                SourceValue array = code.operand(insn, 2);
                if (array != null && array.insns.contains(consumer)) {
                    trace.accept(code.operand(insn, 0));
                }
            }
        }
    }

    static boolean aggregateValue(AbstractInsnNode consumer) {
        return consumer instanceof MethodInsnNode || consumer instanceof TypeInsnNode
                || consumer.getOpcode() == NEWARRAY || consumer.getOpcode() == MULTIANEWARRAY;
    }

    private final Map<Method, List<AbstractInsnNode>> aggregateWrites = new HashMap<>();

    private static boolean aggregateWrite(AbstractInsnNode insn) {
        int opcode = insn.getOpcode();
        return opcode >= IASTORE && opcode <= SASTORE || insn instanceof MethodInsnNode call
                && opcode != INVOKESTATIC && (call.name.equals("<init>") || COLLECTION_MUTATIONS.contains(call.name));
    }

    static List<SourceValue> enclosingConditions(ImageBytecode.Code code, AbstractInsnNode instruction) {
        List<SourceValue> result = new ArrayList<>();
        int index = code.method().instructions.indexOf(instruction);
        for (AbstractInsnNode candidate : code.liveInstructions()) {
            if (code.method().instructions.indexOf(candidate) >= index) {
                break;
            }
            if (candidate instanceof JumpInsnNode branch && branch.getOpcode() != GOTO
                    && code.method().instructions.indexOf(branch.label) > index) {
                var condition = code.operand(branch, 0);
                if (condition != null) {
                    result.add(condition);
                }
            }
        }
        return result;
    }

    private record BuilderInputs(Method method, Set<Integer> locals) {
    }

    private final Map<BuilderInputs, Set<AbstractInsnNode>> builderCache = new HashMap<>();

    Set<AbstractInsnNode> emittedBuilders(ImageBytecode.Code code, Set<Integer> parameters) {
        return builderCache.computeIfAbsent(new BuilderInputs(code.id(), parameters), ignored -> {
            Set<AbstractInsnNode> result = new HashSet<>();
            for (AbstractInsnNode insn : code.liveInstructions()) {
                boolean emitted = insn instanceof MethodInsnNode sink
                        && sink.owner.equals(ImageDispatch.IMAGE_PACKAGE + "SectionWriter")
                        && Set.of("writeEntry", "writeManager").contains(sink.name);
                if (emitted || insn.getOpcode() == ARETURN) {
                    collectEmittedBuilders(code, code.operand(insn, 0), result, new HashSet<>());
                }
                if (insn instanceof MethodInsnNode call && call.owner.endsWith("$Builder")) {
                    SourceValue receiver = code.operand(call, Type.getArgumentTypes(call.desc).length);
                    for (AbstractInsnNode origin : builderOrigins(code, receiver, new HashSet<>())) {
                        if (origin instanceof VarInsnNode parameter && code.method().instructions.indexOf(parameter) < 0
                                && parameters.contains(parameter.var)) {
                            result.add(origin);
                        }
                    }
                }
            }
            // When a live builder includes a nested builder, include the latter's fields too.
            int previousSize;
            do {
                previousSize = result.size();
                for (AbstractInsnNode insn : code.liveInstructions()) {
                    if (!(insn instanceof MethodInsnNode call) || !call.owner.endsWith("$Builder")) {
                        continue;
                    }
                    int arguments = Type.getArgumentTypes(call.desc).length;
                    if (call.getOpcode() == INVOKESTATIC || java.util.Collections.disjoint(result,
                            builderOrigins(code, code.operand(call, arguments), new HashSet<>()))) {
                        continue;
                    }
                    for (int i = 0; i < arguments; i++) {
                        SourceValue source = code.operand(call, i);
                        if (source == null) {
                            continue;
                        }
                        for (AbstractInsnNode origin : source.insns) {
                            if (origin instanceof MethodInsnNode build && build.name.equals("build")
                                    && build.owner.endsWith("$Builder")) {
                                result.addAll(builderOrigins(code, code.operand(build, 0), new HashSet<>()));
                            } else if (origin instanceof MethodInsnNode builder
                                    && Type.getReturnType(builder.desc).getDescriptor().endsWith("$Builder;")) {
                                result.addAll(builderOrigins(code, new SourceValue(1, origin), new HashSet<>()));
                            }
                        }
                    }
                }
            } while (previousSize != result.size());
            return result;
        });
    }

    private void collectEmittedBuilders(ImageBytecode.Code code, SourceValue source,
                                        Set<AbstractInsnNode> builders, Set<AbstractInsnNode> visited) {
        if (source == null) {
            return;
        }
        for (AbstractInsnNode origin : source.insns) {
            if (visited.add(origin)) {
                if (origin instanceof MethodInsnNode build && build.name.equals("build")
                        && build.owner.endsWith("$Builder")) {
                    builders.addAll(builderOrigins(code, code.operand(build, 0), new HashSet<>()));
                }
                aggregateInputs(code, origin, value -> collectEmittedBuilders(code, value, builders, visited));
            }
        }
    }

    Set<AbstractInsnNode> builderOrigins(ImageBytecode.Code code, SourceValue source, Set<AbstractInsnNode> seen) {
        Set<AbstractInsnNode> result = new HashSet<>();
        if (source == null) {
            return result;
        }
        for (AbstractInsnNode origin : source.insns) {
            if (!seen.add(origin)) {
                continue;
            }
            if (origin instanceof MethodInsnNode setter && setter.owner.endsWith("$Builder")
                    && setter.getOpcode() != INVOKESTATIC
                    && Type.getReturnType(setter.desc).equals(Type.getObjectType(setter.owner))) {
                result.addAll(builderOrigins(code, code.operand(setter, Type.getArgumentTypes(setter.desc).length), seen));
            } else if (origin.getOpcode() == CHECKCAST) {
                result.addAll(builderOrigins(code, code.operand(origin, 0), seen));
            } else if (!(origin instanceof VarInsnNode) || code.method().instructions.indexOf(origin) < 0) {
                result.add(origin);
            }
        }
        return result;
    }

    private final Map<BuilderInputs, Set<AbstractInsnNode>> writeDependencies = new HashMap<>();

    Set<AbstractInsnNode> writeDependencies(ImageBytecode.Code code, Set<Integer> parameters) {
        return writeDependencies.computeIfAbsent(new BuilderInputs(code.id(), parameters), ignored -> {
            Set<AbstractInsnNode> dependencies = new HashSet<>();
            Set<AbstractInsnNode> liveBuilders = emittedBuilders(code, parameters);
            for (AbstractInsnNode insn : code.liveInstructions()) {
                if (insn.getOpcode() >= IRETURN && insn.getOpcode() <= ARETURN) {
                    collectWriteDependencies(code, code.operand(insn, 0), dependencies);
                } else if (insn instanceof MethodInsnNode call) {
                    int arguments = Type.getArgumentTypes(call.desc).length;
                    if (call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "SectionWriter")
                            && Set.of("writeEntry", "writeManager").contains(call.name)) {
                        collectWriteDependencies(code, code.operand(call, 0), dependencies);
                    } else if (call.getOpcode() != INVOKESTATIC && call.owner.endsWith("$Builder")
                            && !java.util.Collections.disjoint(liveBuilders,
                                builderOrigins(code, code.operand(call, arguments), new HashSet<>()))) {
                        for (int i = 0; i < arguments; i++) {
                            collectWriteDependencies(code, code.operand(call, i), dependencies);
                        }
                    }
                }
            }
            return dependencies;
        });
    }

    boolean isEmittedBuilder(ImageBytecode.Code code, SourceValue value, Set<Integer> parameters) {
        return !java.util.Collections.disjoint(emittedBuilders(code, parameters),
                builderOrigins(code, value, new HashSet<>()));
    }

    private void collectWriteDependencies(ImageBytecode.Code code, SourceValue source, Set<AbstractInsnNode> result) {
        if (source == null) {
            return;
        }
        for (AbstractInsnNode origin : source.insns) {
            if (!result.add(origin)) {
                continue;
            }
            if (origin instanceof MethodInsnNode call) {
                int operands = Type.getArgumentTypes(call.desc).length + (call.getOpcode() == INVOKESTATIC ? 0 : 1);
                for (int i = 0; i < operands; i++) {
                    collectWriteDependencies(code, code.operand(call, i), result);
                }
            } else if (origin.getOpcode() == GETFIELD) {
                collectWriteDependencies(code, code.operand(origin, 0), result);
            } else {
                traceOperands(code, origin, operand -> collectWriteDependencies(code, operand, result));
            }
            aggregateInputs(code, origin, operand -> collectWriteDependencies(code, operand, result));
        }
    }

    static boolean valueOperation(MethodInsnNode call) {
        if (boxedValue(call) || boxedNumber(call.owner) && call.name.endsWith("Value")) {
            return true;
        }
        if ((call.name.startsWith("toProto") || call.name.startsWith("fromProto"))
                && Type.getArgumentTypes(call.desc).length == 1 && call.getOpcode() == INVOKESTATIC) {
            return true;
        }
        if (call.owner.equals(ImageDispatch.PAIR) && call.name.equals("create")
                || call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "ProtoEnums")
                || call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "ProtoMaps")
                || call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "ProtoLists")
                || call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "ProtoDateTimes")
                || call.owner.equals(ImageDispatch.IMAGE_PACKAGE + "ThriftBytes")
                    && Set.of("toBytes", "fromBytes").contains(call.name)
                || call.owner.equals("com/google/protobuf/ByteString")
                || call.owner.equals("com/google/common/base/Strings")
                    && Set.of("emptyToNull", "nullToEmpty").contains(call.name)
                || call.owner.equals("java/util/Collections") && call.name.startsWith("unmodifiable")
                || call.owner.equals("com/starrocks/common/Range") && call.getOpcode() != INVOKESTATIC
                || call.owner.equals("com/starrocks/sql/automv/util/TieredList") && call.name.equals("iterator")
                || call.owner.equals("com/starrocks/sql/automv/util/TieredList$Builder")
                    && Set.of("add", "addAll", "build").contains(call.name)
                || call.owner.equals("com/starrocks/persist/ExpressionSerializedObject") && call.name.equals("create")
                || call.owner.equals("com/starrocks/persist/ColumnIdExpr")
                    && Set.of("toSql", "fromSql").contains(call.name)
                || call.owner.equals("com/starrocks/catalog/RecycleRangePartitionInfo")
                    && Set.of("serializeRange", "deserializeRange").contains(call.name)
                || call.owner.equals("com/starrocks/catalog/ColumnId") && call.name.equals("create")
                || call.owner.equals("java/util/Objects") && call.name.equals("requireNonNull")
                || call.owner.equals("java/util/UUID") && Set.of("toString", "fromString").contains(call.name)
                || call.owner.equals("java/lang/String")
                    && Set.of("valueOf", "getBytes", "strip", "trim", "replace", "toLowerCase", "toUpperCase").contains(call.name)
                || call.owner.equals("com/google/common/base/Preconditions") && call.name.equals("checkNotNull")
                || call.owner.startsWith("java/time/")
                || call.owner.equals("java/math/BigDecimal") && Set.of("toPlainString", "toString").contains(call.name)
                || call.name.equals("valueOf") && call.desc.equals("(Ljava/lang/String;)L" + call.owner + ";")
                || call.name.equals("name") && call.desc.equals("()Ljava/lang/String;")
                || call.owner.equals("java/util/Arrays") && Set.of("asList", "copyOf").contains(call.name)
                || call.owner.equals("java/lang/Math") || call.owner.equals("java/lang/StrictMath")) {
            return true;
        }
        return (call.owner.startsWith("java/util/") || call.owner.startsWith("com/google/common/collect/")
                || call.owner.startsWith("com/google/protobuf/") || call.owner.equals("java/lang/Iterable"))
                && Set.of("iterator", "next", "get", "getKey", "getValue", "entrySet", "values", "stream",
                        "copyOf", "toArray", "collect", "of", "map", "filter", "newArrayList", "newHashMap",
                        "newLinkedHashSet", "newHashSet", "immutableEnumSet", "getFirst", "getSecond",
                        "cellSet", "rowMap", "columnMap", "newLinkedHashMap", "newConcurrentMap", "getValueOrDefault",
                        "asList", "asMap", "newCopyOnWriteArrayList").contains(call.name);
    }

    static void traceOperands(ImageBytecode.Code code, AbstractInsnNode origin,
                                      Consumer<SourceValue> trace) {
        if (origin instanceof InvokeDynamicInsnNode dynamic
                && dynamic.bsm.getOwner().equals("java/lang/invoke/StringConcatFactory")) {
            for (int i = 0; i < Type.getArgumentTypes(dynamic.desc).length; i++) {
                trace.accept(code.operand(dynamic, i));
            }
            return;
        }
        int operands = switch (origin.getOpcode()) {
            case CHECKCAST, ARRAYLENGTH, INEG, LNEG, FNEG, DNEG,
                    I2L, I2F, I2D, L2I, L2F, L2D, F2I, F2L, F2D, D2I, D2L, D2F, I2B, I2C, I2S -> 1;
            case IADD, LADD, FADD, DADD, ISUB, LSUB, FSUB, DSUB, IMUL, LMUL, FMUL, DMUL, IDIV, LDIV, FDIV, DDIV,
                    IAND, LAND, IOR, LOR, IXOR, LXOR, ISHL, LSHL, ISHR, LSHR, IUSHR, LUSHR,
                    AALOAD, IALOAD, LALOAD, FALOAD, DALOAD, BALOAD, CALOAD, SALOAD -> 2;
            default -> 0;
        };
        for (int i = 0; i < operands; i++) {
            trace.accept(code.operand(origin, i));
        }
    }

    private static boolean boxedValue(MethodInsnNode call) {
        return call.getOpcode() == INVOKESTATIC && call.name.equals("valueOf")
                && Type.getArgumentTypes(call.desc).length == 1 && boxedNumber(call.owner);
    }

    private static boolean boxedNumber(String owner) {
        return Set.of("java/lang/Integer", "java/lang/Long", "java/lang/Byte", "java/lang/Short", "java/lang/Boolean",
                "java/lang/Character", "java/lang/Double", "java/lang/Float", "java/lang/Number").contains(owner);
    }
}
