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

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.FieldNode;
import org.objectweb.asm.tree.MethodNode;

import java.io.InputStream;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

final class ClassFiles {
    static final class Unresolved extends RuntimeException {
        Unresolved(String message) {
            super(message);
        }
    }

    static final String SERIALIZED_NAME = "Lcom/google/gson/annotations/SerializedName;";

    record Method(String owner, String name, String descriptor) {
        Method(Handle handle) {
            this(handle.getOwner(), handle.getName(), handle.getDesc());
        }

        @Override
        public String toString() {
            return owner.replace('/', '.') + '#' + name + descriptor;
        }
    }

    record Field(String owner, String name, String descriptor) {
        @Override
        public String toString() {
            return owner.replace('/', '.') + '#' + name + ':' + descriptor;
        }
    }

    record Parameterized(Class<?> raw, List<java.lang.reflect.Type> parameters) implements ParameterizedType {
        Parameterized {
            parameters = List.copyOf(parameters);
        }

        @Override
        public java.lang.reflect.Type[] getActualTypeArguments() {
            return parameters.toArray(java.lang.reflect.Type[]::new);
        }

        @Override
        public java.lang.reflect.Type getRawType() {
            return raw;
        }

        @Override
        public java.lang.reflect.Type getOwnerType() {
            return raw.getDeclaringClass();
        }
    }

    private final Map<String, ClassNode> classes = new HashMap<>();
    private final Map<String, String> digests = new TreeMap<>();
    private final ClassLoader loader = ClassFiles.class.getClassLoader();

    ClassNode node(String name) {
        return classes.computeIfAbsent(name, this::read);
    }

    private ClassNode read(String name) {
        String resource = name + ".class";
        try (InputStream stream = loader.getResourceAsStream(resource)) {
            if (stream == null) {
                throw new IllegalStateException("Missing bytecode for " + name);
            }
            byte[] bytes = stream.readAllBytes();
            ClassNode result = parse(bytes);
            if (result.fields.stream().anyMatch(field -> field.name.equals("$jacocoData"))
                    || result.methods.stream().anyMatch(method -> method.name.equals("$jacocoInit"))) {
                // Maven's offline instrument goal keeps the original class next to target/classes.
                Path location = Path.of(Objects.requireNonNull(javaClass(name).getProtectionDomain()
                        .getCodeSource()).getLocation().toURI());
                Path original = location.resolveSibling("generated-classes").resolve("jacoco").resolve(resource);
                bytes = Files.readAllBytes(original);
                result = parse(bytes);
            }
            digests.put(name, HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)));
            return result;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read bytecode for " + name, e);
        }
    }

    private static ClassNode parse(byte[] bytes) {
        ClassNode node = new ClassNode();
        new ClassReader(bytes).accept(node, ClassReader.SKIP_FRAMES);
        return node;
    }

    Class<?> javaClass(String name) {
        try {
            return Class.forName(name.replace('/', '.'), false, loader);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Class is missing from the FE classpath: " + name, e);
        }
    }

    Method resolve(Method method) {
        Method found = findMethod(method);
        if (found == null) {
            throw new Unresolved("Cannot resolve " + method);
        }
        return found;
    }

    Method findMethod(Method method) {
        for (String name = method.owner(); name != null; name = node(name).superName) {
            String owner = name;
            if (node(name).methods.stream()
                    .anyMatch(m -> m.name.equals(method.name()) && m.desc.equals(method.descriptor()))) {
                return new Method(owner, method.name(), method.descriptor());
            }
        }
        return null;
    }

    MethodNode body(Method method) {
        return node(method.owner()).methods.stream()
                .filter(m -> m.name.equals(method.name()) && m.desc.equals(method.descriptor())).findFirst()
                .orElseThrow(() -> new Unresolved("Method not found " + method));
    }

    Field resolve(Field field) {
        Field match = resolveField(field.owner(), field.name(), field.descriptor());
        if (match == null) {
            throw new Unresolved("Field not found " + field);
        }
        return match;
    }

    // JVM field resolution uses the declaring member, including fields referenced through a subtype.
    private Field resolveField(String owner, String name, String descriptor) {
        if (owner == null) {
            return null;
        }
        ClassNode node = node(owner);
        for (FieldNode field : node.fields) {
            if (field.name.equals(name) && field.desc.equals(descriptor)) {
                return new Field(owner, name, descriptor);
            }
        }
        for (String type : node.interfaces) {
            Field match = resolveField(type, name, descriptor);
            if (match != null) {
                return match;
            }
        }
        return resolveField(node.superName, name, descriptor);
    }

    FieldNode field(Field field) {
        return node(field.owner()).fields.stream().filter(f -> f.name.equals(field.name())
                && f.desc.equals(field.descriptor())).findFirst().orElseThrow();
    }

    List<Field> serializedFields(Class<?> type) {
        List<Field> fields = new ArrayList<>();
        for (Class<?> owner = type; owner != null && owner != Object.class; owner = owner.getSuperclass()) {
            ClassNode node = node(Type.getInternalName(owner));
            for (FieldNode field : node.fields) {
                int excluded = org.objectweb.asm.Opcodes.ACC_STATIC | org.objectweb.asm.Opcodes.ACC_TRANSIENT
                        | org.objectweb.asm.Opcodes.ACC_SYNTHETIC | org.objectweb.asm.Opcodes.ACC_ENUM;
                if ((field.access & excluded) == 0 && field.visibleAnnotations != null
                        && field.visibleAnnotations.stream().anyMatch(a -> a.desc.equals(SERIALIZED_NAME))) {
                    fields.add(new Field(node.name, field.name, field.desc));
                }
            }
        }
        return fields;
    }

    java.lang.reflect.Type fieldType(Field field, java.lang.reflect.Type receiver) {
        Class<?> declaring = javaClass(field.owner());
        try {
            java.lang.reflect.Type owner = receiver;
            while (raw(owner) != declaring) {
                java.lang.reflect.Type parent = raw(owner).getGenericSuperclass();
                if (parent == null) {
                    throw new Unresolved("Cannot bind type of " + field + " on " + receiver);
                }
                owner = bind(parent, owner);
            }
            return bind(declaring.getDeclaredField(field.name()).getGenericType(), owner);
        } catch (NoSuchFieldException e) {
            throw new IllegalStateException("Reflection and bytecode disagree for " + field, e);
        }
    }

    static Class<?> raw(java.lang.reflect.Type type) {
        if (type instanceof Class<?> cls) {
            return cls;
        }
        if (type instanceof ParameterizedType param && param.getRawType() instanceof Class<?> cls) {
            return cls;
        }
        if (type instanceof GenericArrayType array) {
            return raw(array.getGenericComponentType()).arrayType();
        }
        if (type instanceof TypeVariable<?> variable) {
            return raw(variable.getBounds()[0]);
        }
        if (type instanceof WildcardType wildcard) {
            return raw(wildcard.getUpperBounds()[0]);
        }
        throw new Unresolved("Unbound type " + type);
    }

    private static java.lang.reflect.Type bind(java.lang.reflect.Type type, java.lang.reflect.Type context) {
        if (type instanceof TypeVariable<?> variable && context instanceof ParameterizedType param) {
            int index = Arrays.asList(raw(context).getTypeParameters()).indexOf(variable);
            if (index >= 0) {
                return param.getActualTypeArguments()[index];
            }
        }
        if (type instanceof ParameterizedType param) {
            return new Parameterized(raw(param), Arrays.stream(param.getActualTypeArguments())
                    .map(arg -> bind(arg, context)).toList());
        }
        return type;
    }

    Map<String, String> digests() {
        return Map.copyOf(digests);
    }
}
