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
import com.starrocks.persist.image.coverage.ClassFiles.Field;
import com.starrocks.persist.image.coverage.ClassFiles.Method;
import com.starrocks.persist.image.coverage.ClassFiles.Unresolved;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.signature.SignatureReader;
import org.objectweb.asm.signature.SignatureVisitor;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.InvokeDynamicInsnNode;
import org.objectweb.asm.tree.LdcInsnNode;
import org.objectweb.asm.tree.LocalVariableNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.MethodNode;
import org.objectweb.asm.tree.TypeInsnNode;
import org.objectweb.asm.tree.VarInsnNode;
import org.objectweb.asm.tree.analysis.Analyzer;
import org.objectweb.asm.tree.analysis.AnalyzerException;
import org.objectweb.asm.tree.analysis.Frame;
import org.objectweb.asm.tree.analysis.SourceInterpreter;
import org.objectweb.asm.tree.analysis.SourceValue;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

final class ImageBytecode implements Opcodes {
    private final ClassFiles classes;
    private final Map<Method, Code> methods = new HashMap<>();

    ImageBytecode(ClassFiles classes) {
        this.classes = classes;
    }

    record Code(Method id, MethodNode method, Frame<SourceValue>[] frames) {
        List<AbstractInsnNode> liveInstructions() {
            return Arrays.stream(method.instructions.toArray())
                    .filter(insn -> insn.getOpcode() >= 0 && frames[method.instructions.indexOf(insn)] != null).toList();
        }

        SourceValue operand(AbstractInsnNode insn, int fromTop) {
            Frame<SourceValue> frame = frames[method.instructions.indexOf(insn)];
            return frame == null || frame.getStackSize() <= fromTop ? null
                    : frame.getStack(frame.getStackSize() - 1 - fromTop);
        }

        int line(AbstractInsnNode insn) {
            for (AbstractInsnNode previous = insn; previous != null; previous = previous.getPrevious()) {
                if (previous instanceof org.objectweb.asm.tree.LineNumberNode line) {
                    return line.line;
                }
            }
            return -1;
        }

        LocalVariableNode local(VarInsnNode load) {
            int index = method.instructions.indexOf(load);
            if (method.localVariables == null) {
                return null;
            }
            return method.localVariables.stream().filter(local -> local.index == load.var
                    && method.instructions.indexOf(local.start) <= index
                    && index < method.instructions.indexOf(local.end)).findFirst().orElse(null);
        }
    }

    Code code(Method id) {
        return methods.computeIfAbsent(id, this::analyze);
    }

    private Code analyze(Method id) {
        MethodNode body = classes.body(id);
        SourceInterpreter source = new SourceInterpreter(ASM7) {
            @Override
            public SourceValue newParameterValue(boolean instance, int local, Type type) {
                return new SourceValue(type.getSize(), new VarInsnNode(ALOAD, local));
            }

            @Override
            public SourceValue copyOperation(AbstractInsnNode insn, SourceValue value) {
                if (insn.getOpcode() == ALOAD) {
                    // Preserve the load site as well as incoming sources. The local
                    // variable signature carries generic types erased from stack operands.
                    Set<AbstractInsnNode> origins = new HashSet<>(value.insns);
                    origins.add(insn);
                    return new SourceValue(value.size, origins);
                }
                return value;
            }
        };
        try {
            return new Code(id, body, new Analyzer<>(source).analyze(id.owner(), body));
        } catch (AnalyzerException e) {
            throw new Unresolved("Cannot read bytecode of " + id + ": " + e.getMessage());
        }
    }

    Set<java.lang.reflect.Type> types(Code code, SourceValue value) {
        return types(code, value, new HashSet<>());
    }

    private Set<java.lang.reflect.Type> types(Code code, SourceValue value, Set<AbstractInsnNode> active) {
        Set<java.lang.reflect.Type> result = new LinkedHashSet<>();
        if (value == null) {
            return result;
        }
        for (AbstractInsnNode origin : value.insns) {
            if (active.add(origin)) {
                result.addAll(types(code, origin, active));
                active.remove(origin);
            }
        }
        return result;
    }

    private Set<java.lang.reflect.Type> types(Code code, AbstractInsnNode origin, Set<AbstractInsnNode> active) {
        if (origin instanceof VarInsnNode load && load.getOpcode() == ALOAD) {
            return Set.of(localType(code, load));
        }
        if (origin instanceof TypeInsnNode typed) {
            Class<?> type = classes.javaClass(typed.desc);
            if (origin.getOpcode() == CHECKCAST) {
                Set<java.lang.reflect.Type> input = types(code, code.operand(origin, 0), active);
                Set<java.lang.reflect.Type> matches = new LinkedHashSet<>();
                for (java.lang.reflect.Type candidate : input) {
                    if (type.isAssignableFrom(ClassFiles.raw(candidate))) {
                        matches.add(candidate);
                    }
                }
                if (!matches.isEmpty()) {
                    return matches;
                }
            }
            return Set.of(origin.getOpcode() == ANEWARRAY ? type.arrayType() : type);
        }
        if (origin instanceof FieldInsnNode read) {
            Field field = classes.resolve(new Field(read.owner, read.name, read.desc));
            Set<java.lang.reflect.Type> receivers = read.getOpcode() == GETSTATIC
                    ? Set.of(classes.javaClass(field.owner())) : types(code, code.operand(read, 0), active);
            Set<java.lang.reflect.Type> values = new LinkedHashSet<>();
            for (java.lang.reflect.Type receiver : receivers) {
                if (classes.javaClass(field.owner()).isAssignableFrom(ClassFiles.raw(receiver))) {
                    values.add(classes.fieldType(field, receiver));
                }
            }
            return values.isEmpty() ? Set.of(fieldType(field)) : values;
        }
        if (origin instanceof MethodInsnNode call) {
            return returnTypes(code, call, active);
        }
        if (origin instanceof LdcInsnNode literal && literal.cst != null) {
            return Set.of(literal.cst.getClass());
        }
        if (origin.getOpcode() == AALOAD) {
            Set<java.lang.reflect.Type> elements = new LinkedHashSet<>();
            for (java.lang.reflect.Type array : types(code, code.operand(origin, 1), active)) {
                if (array instanceof GenericArrayType generic) {
                    elements.add(generic.getGenericComponentType());
                } else if (ClassFiles.raw(array).isArray()) {
                    elements.add(ClassFiles.raw(array).getComponentType());
                }
            }
            return elements;
        }
        return Set.of();
    }

    private java.lang.reflect.Type localType(Code code, VarInsnNode load) {
        if (code.method().instructions.indexOf(load) >= 0) {
            LocalVariableNode local = code.local(load);
            if (local != null) {
                if (local.signature != null) {
                    return signature(local.signature);
                }
                return classes.javaClass(Type.getType(local.desc).getInternalName());
            }
        }
        if ((code.method().access & ACC_STATIC) == 0 && load.var == 0) {
            return classes.javaClass(code.id().owner());
        }
        int index = (code.method().access & ACC_STATIC) == 0 ? 1 : 0;
        java.lang.reflect.Method method = reflective(code.id());
        java.lang.reflect.Type[] parameters = method == null ? null : method.getGenericParameterTypes();
        Type[] descriptors = Type.getArgumentTypes(code.id().descriptor());
        for (int i = 0; i < descriptors.length; i++) {
            if (load.var == index) {
                return parameters == null ? classType(descriptors[i]) : parameters[i];
            }
            index += descriptors[i].getSize();
        }
        return Object.class;
    }

    private java.lang.reflect.Type fieldType(Field field) {
        try {
            return classes.javaClass(field.owner()).getDeclaredField(field.name()).getGenericType();
        } catch (NoSuchFieldException e) {
            throw new Unresolved("Missing field " + field);
        }
    }

    private Set<java.lang.reflect.Type> returnTypes(Code code, MethodInsnNode call, Set<AbstractInsnNode> active) {
        java.lang.reflect.Method method = reflective(new Method(call.owner, call.name, call.desc));
        if (method == null) {
            return Set.of(classType(Type.getReturnType(call.desc)));
        }
        java.lang.reflect.Type generic = method.getGenericReturnType();
        java.lang.reflect.Type[] parameters = method.getGenericParameterTypes();
        Set<java.lang.reflect.Type> receivers = call.getOpcode() == INVOKESTATIC
                ? Set.of(method.getDeclaringClass()) : types(code, code.operand(call, parameters.length), active);
        Set<java.lang.reflect.Type> values = new LinkedHashSet<>();
        for (java.lang.reflect.Type receiver : receivers) {
            if (!method.getDeclaringClass().isAssignableFrom(ClassFiles.raw(receiver))) {
                continue;
            }
            TypeToken<?> context = TypeToken.of(receiver);
            java.lang.reflect.Type result = context.resolveType(generic).getType();
            // Arguments such as Class<T>, Collection<T> and Map<K,V> also bind
            // generic method return types. The caller's bytecode usually adds a
            // CHECKCAST if a library operation erases the result type.
            Map<TypeVariable<?>, java.lang.reflect.Type> bindings = new HashMap<>();
            if (method.getTypeParameters().length != 0) {
                for (int at = 0; at < parameters.length; at++) {
                    int fromTop = parameters.length - 1 - at;
                    bindArgument(context.resolveType(parameters[at]).getType(), code, code.operand(call, fromTop),
                            active, bindings);
                }
            }
            values.add(substitute(result, bindings));
        }
        return values.isEmpty() ? Set.of(generic) : values;
    }

    private void bindArgument(java.lang.reflect.Type target, Code code, SourceValue source, Set<AbstractInsnNode> active,
                              Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        if (target instanceof ParameterizedType parameterized && parameterized.getRawType() == Class.class
                && source != null) {
            for (AbstractInsnNode origin : source.insns) {
                if (origin instanceof LdcInsnNode literal && literal.cst instanceof Type type && type.getSort() == Type.OBJECT) {
                    bind(parameterized.getActualTypeArguments()[0], classes.javaClass(type.getInternalName()), bindings);
                }
            }
            return;
        }
        for (java.lang.reflect.Type actual : types(code, source, active)) {
            bind(target, actual, bindings);
        }
    }

    private static void bind(java.lang.reflect.Type target, java.lang.reflect.Type value,
                             Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        if (target instanceof TypeVariable<?> variable && ClassFiles.raw(value) != Object.class) {
            bindings.putIfAbsent(variable, value);
        } else if (target instanceof WildcardType wildcard) {
            bind(bound(wildcard), value, bindings);
        } else if (target instanceof ParameterizedType generic && value instanceof ParameterizedType
                && ClassFiles.raw(target).isAssignableFrom(ClassFiles.raw(value))) {
            TypeToken<?> actual = TypeToken.of(value);
            TypeVariable<?>[] slots = ClassFiles.raw(target).getTypeParameters();
            for (int i = 0; i < slots.length; i++) {
                bind(generic.getActualTypeArguments()[i], actual.resolveType(slots[i]).getType(), bindings);
            }
        }
    }

    static java.lang.reflect.Type substitute(java.lang.reflect.Type type,
                                             Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        if (type instanceof TypeVariable<?> variable) {
            return bindings.getOrDefault(variable, type);
        }
        if (type instanceof WildcardType wildcard) {
            return substitute(bound(wildcard), bindings);
        }
        if (type instanceof ParameterizedType parameterized) {
            return new ClassFiles.Parameterized(ClassFiles.raw(type), Arrays.stream(parameterized.getActualTypeArguments())
                    .map(arg -> substitute(arg, bindings)).toList());
        }
        return type;
    }

    private static java.lang.reflect.Type bound(WildcardType wildcard) {
        return wildcard.getLowerBounds().length == 0 ? wildcard.getUpperBounds()[0] : wildcard.getLowerBounds()[0];
    }

    private java.lang.reflect.Type signature(String signature) {
        List<java.lang.reflect.Type> result = new ArrayList<>();
        new SignatureReader(signature).acceptType(signatureVisitor(result::add));
        return result.get(0);
    }

    private SignatureVisitor signatureVisitor(Consumer<java.lang.reflect.Type> sink) {
        return new SignatureVisitor(ASM7) {
            private final List<java.lang.reflect.Type> arguments = new ArrayList<>();
            private String owner;

            @Override
            public void visitClassType(String type) {
                owner = type;
            }

            @Override
            public void visitInnerClassType(String name) {
                owner += '$' + name;
                arguments.clear();
            }

            @Override
            public SignatureVisitor visitTypeArgument(char wildcard) {
                return signatureVisitor(arguments::add);
            }

            @Override
            public void visitTypeArgument() {
                arguments.add(Object.class);
            }

            @Override
            public void visitTypeVariable(String name) {
                sink.accept(Object.class);
            }

            @Override
            public SignatureVisitor visitArrayType() {
                return signatureVisitor(type -> sink.accept(ClassFiles.raw(type).arrayType()));
            }

            @Override
            public void visitBaseType(char descriptor) {
                sink.accept(classType(Type.getType(String.valueOf(descriptor))));
            }

            @Override
            public void visitEnd() {
                Class<?> type = classes.javaClass(owner);
                sink.accept(arguments.isEmpty() ? type : new ClassFiles.Parameterized(type, arguments));
            }
        };
    }

    private Class<?> classType(Type type) {
        return switch (type.getSort()) {
            case Type.VOID -> void.class;
            case Type.BOOLEAN -> boolean.class;
            case Type.BYTE -> byte.class;
            case Type.CHAR -> char.class;
            case Type.SHORT -> short.class;
            case Type.INT -> int.class;
            case Type.LONG -> long.class;
            case Type.FLOAT -> float.class;
            case Type.DOUBLE -> double.class;
            case Type.ARRAY, Type.OBJECT -> classes.javaClass(type.getInternalName());
            default -> Object.class;
        };
    }

    private java.lang.reflect.Method reflective(Method method) {
        if (method.name().startsWith("<")) {
            return null;
        }
        Class<?> owner = classes.javaClass(method.owner());
        for (Class<?> current = owner; current != null; current = current.getSuperclass()) {
            for (java.lang.reflect.Method candidate : current.getDeclaredMethods()) {
                if (candidate.getName().equals(method.name())
                        && Type.getMethodDescriptor(candidate).equals(method.descriptor())) {
                    return candidate;
                }
            }
        }
        for (java.lang.reflect.Method candidate : owner.getMethods()) {
            if (candidate.getName().equals(method.name()) && Type.getMethodDescriptor(candidate).equals(method.descriptor())) {
                return candidate;
            }
        }
        return null;
    }

    static Method target(MethodInsnNode call) {
        return new Method(call.owner, call.name, call.desc);
    }

    static Method callback(InvokeDynamicInsnNode lambda) {
        if (lambda.bsm.getOwner().equals("java/lang/invoke/LambdaMetafactory") && lambda.bsmArgs.length >= 2
                && lambda.bsmArgs[1] instanceof Handle handle) {
            return new Method(handle);
        }
        return null;
    }
}
