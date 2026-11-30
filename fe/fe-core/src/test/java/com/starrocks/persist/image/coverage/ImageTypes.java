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

import com.google.common.collect.Multimap;
import com.google.common.collect.Table;
import com.google.common.reflect.TypeToken;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.Pair;
import com.starrocks.common.Range;
import com.starrocks.persist.gson.RuntimeTypeAdapterFactory;
import com.starrocks.persist.gson.internal.RuntimeTypeAdapterTypes;
import com.starrocks.persist.image.coverage.ClassFiles.Field;
import com.starrocks.persist.image.coverage.ClassFiles.Unresolved;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.LdcInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.analysis.SourceValue;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class ImageTypes {
    private static final String GLOBAL_STATE = "com/starrocks/server/GlobalStateMgr";
    private static final String EXTENSION = "com/starrocks/extension/StarRocksExtension";
    private static final String GSON_SUBTYPES = "com/starrocks/persist/gson/RuntimeTypeAdapterFactory";
    private static final String SUBTYPE_REGISTRATION = "registerSubtype";

    record Property(Field field, String jsonName, Class<?> concrete, String pairType) {
        @Override
        public String toString() {
            return field.toString();
        }
    }

    record Inventory(List<Property> fields, Set<Class<?>> variants) {
    }

    private final ClassFiles classes;
    private final Map<String, Set<String>> children = new HashMap<>();
    private final Map<String, List<String>> implementations = new HashMap<>();
    private final Map<Class<?>, Set<Class<?>>> gsonSubtypes = new HashMap<>();
    private final Set<Class<?>> gsonVariantClasses = new HashSet<>();

    ImageTypes(ClassFiles classes, ImageBytecode bytecode) {
        this.classes = classes;
        indexHierarchy();
        loadGsonSubtypes(bytecode);
        gsonSubtypes.values().forEach(gsonVariantClasses::addAll);
    }

    List<String> implementations(String type) {
        return implementations.computeIfAbsent(type, name -> {
            Set<String> descendants = new LinkedHashSet<>();
            addDescendants(name, descendants);
            return descendants.stream().filter(candidate -> {
                Class<?> cls = classes.javaClass(candidate);
                return !cls.isInterface() && !Modifier.isAbstract(cls.getModifiers());
            }).sorted().toList();
        });
    }

    List<String> gsonVariants(Class<?> type) {
        return gsonVariantClasses.stream().filter(type::isAssignableFrom).map(Type::getInternalName).sorted().toList();
    }

    private void addDescendants(String type, Set<String> result) {
        if (result.add(type)) {
            for (String child : children.getOrDefault(type, Set.of())) {
                addDescendants(child, result);
            }
        }
    }

    private void indexHierarchy() {
        // Include all FE module output directories in the test classpath. The
        // dispatcher location also works when a launcher wraps the classpath.
        Set<Path> directories = new LinkedHashSet<>();
        try {
            directories.add(Path.of(classes.javaClass(GLOBAL_STATE).getProtectionDomain()
                    .getCodeSource().getLocation().toURI()));
        } catch (Exception e) {
            throw new IllegalStateException("Cannot locate FE classes", e);
        }
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        for (String entry : classpath.split(java.io.File.pathSeparator)) {
            Path dir = Path.of(entry);
            if (dir.endsWith("classes") && Files.isDirectory(dir.resolve("com/starrocks"))) {
                directories.add(dir);
            }
        }
        for (Path dir : directories) {
            try (var paths = Files.walk(dir.resolve("com/starrocks"))) {
                paths.filter(path -> path.toString().endsWith(".class")).forEach(this::indexClass);
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot index " + dir, e);
            }
        }
    }

    private void indexClass(Path file) {
        try (InputStream stream = Files.newInputStream(file)) {
            ClassReader cls = new ClassReader(stream);
            if (cls.getSuperName() != null) {
                children.computeIfAbsent(cls.getSuperName(), ignored -> new LinkedHashSet<>()).add(cls.getClassName());
            }
            for (String iface : cls.getInterfaces()) {
                children.computeIfAbsent(iface, ignored -> new LinkedHashSet<>()).add(cls.getClassName());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + file, e);
        }
    }

    private void loadGsonSubtypes(ImageBytecode bytecode) {
        RuntimeTypeAdapterTypes.CLAZZ_TO_RUNTIME_TYPE_ADAPTOR_FACTORIES.forEach((base, factory) ->
                gsonSubtypes.put(base, labels(factory)));
        for (String extension : implementations(EXTENSION)) {
            for (var method : classes.node(extension).methods) {
                if (Arrays.stream(method.instructions.toArray()).noneMatch(insn -> insn instanceof MethodInsnNode call
                        && call.owner.equals(GSON_SUBTYPES) && call.name.equals(SUBTYPE_REGISTRATION))) {
                    continue;
                }
                var code = bytecode.code(new ClassFiles.Method(extension, method.name, method.desc));
                for (var insn : code.liveInstructions()) {
                    if (insn instanceof MethodInsnNode call && call.owner.equals(GSON_SUBTYPES)
                            && call.name.equals(SUBTYPE_REGISTRATION)) {
                        SourceValue argument = code.operand(call, Type.getArgumentTypes(call.desc).length - 1);
                        for (var origin : argument.insns) {
                            if (origin instanceof LdcInsnNode literal && literal.cst instanceof Type subtype) {
                                Class<?> child = classes.javaClass(subtype.getInternalName());
                                gsonSubtypes.forEach((base, variants) -> {
                                    if (base.isAssignableFrom(child)) {
                                        variants.add(child);
                                    }
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    private static Set<Class<?>> labels(RuntimeTypeAdapterFactory<?> factory) {
        try {
            var field = RuntimeTypeAdapterFactory.class.getDeclaredField("labelToSubtype");
            field.setAccessible(true);
            Set<Class<?>> result = new LinkedHashSet<>();
            for (Object subtype : ((Map<?, ?>) field.get(factory)).values()) {
                result.add((Class<?>) subtype);
            }
            return result;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read Gson subtype registrations", e);
        }
    }

    Inventory inventory(Collection<java.lang.reflect.Type> roots) {
        Map<List<Object>, Property> fields = new LinkedHashMap<>();
        Set<java.lang.reflect.Type> visited = new HashSet<>();
        Set<Class<?>> persistedVariants = new LinkedHashSet<>();
        for (java.lang.reflect.Type root : roots) {
            inventory(root, visited, fields, persistedVariants);
        }
        return new Inventory(new ArrayList<>(fields.values()), persistedVariants);
    }

    private void inventory(java.lang.reflect.Type type, Set<java.lang.reflect.Type> visited,
                           Map<List<Object>, Property> fields, Set<Class<?>> persistedVariants) {
        if (!visited.add(type)) {
            return;
        }
        Class<?> raw = ClassFiles.raw(type);
        if (type instanceof GenericArrayType array) {
            inventory(array.getGenericComponentType(), visited, fields, persistedVariants);
        } else if (raw.isArray()) {
            inventory(raw.getComponentType(), visited, fields, persistedVariants);
        } else if (raw == Range.class || Map.class.isAssignableFrom(raw) || Collection.class.isAssignableFrom(raw)
                || Multimap.class.isAssignableFrom(raw) || Table.class.isAssignableFrom(raw)) {
            // Gson's RangeAdapter serializes both bounds as values of the range's element type.
            if (!(type instanceof ParameterizedType generic)) {
                throw new Unresolved("Raw V2 container " + type);
            }
            for (var component : generic.getActualTypeArguments()) {
                inventory(component, visited, fields, persistedVariants);
            }
        } else if (type instanceof TypeVariable<?> || type instanceof WildcardType) {
            inventory(raw, visited, fields, persistedVariants);
        } else if (raw.getName().startsWith("com.starrocks.") && !raw.isEnum()) {
            Set<Class<?>> variants = new LinkedHashSet<>(gsonSubtypes.getOrDefault(raw, Set.of()));
            gsonSubtypes.values().stream().filter(family -> family.contains(raw))
                    .forEach(family -> family.stream().filter(raw::isAssignableFrom).forEach(variants::add));
            persistedVariants.addAll(variants);
            if (gsonVariantClasses.contains(raw)) {
                persistedVariants.add(raw);
            }
            if (variants.isEmpty() && (raw.isInterface() || Modifier.isAbstract(raw.getModifiers()))) {
                implementations(Type.getInternalName(raw)).forEach(name -> variants.add(classes.javaClass(name)));
                if (variants.isEmpty()) {
                    throw new Unresolved("V2 payload subtype is unbound: " + type);
                }
            }
            if (!Modifier.isAbstract(raw.getModifiers()) && !raw.isInterface()) {
                model(type, raw, visited, fields, persistedVariants);
            }
            for (Class<?> variant : variants) {
                if (variant != raw) {
                    model(variant, variant, visited, fields, persistedVariants);
                }
            }
        }
    }

    private void model(java.lang.reflect.Type type, Class<?> raw, Set<java.lang.reflect.Type> visited,
                       Map<List<Object>, Property> fields, Set<Class<?>> persistedVariants) {
        String pair = raw == Pair.class ? pairType(type) : "";
        if (raw == Pair.class && pair == null) {
            throw new Unresolved("Raw V2 pair " + type);
        }
        for (Field field : classes.serializedFields(raw)) {
            try {
                java.lang.reflect.Field member = classes.javaClass(field.owner()).getDeclaredField(field.name());
                Property property = new Property(field, member.getAnnotation(SerializedName.class).value(), raw, pair);
                fields.putIfAbsent(List.of(field, raw, pair), property);
                inventory(TypeToken.of(type).resolveType(member.getGenericType()).getType(), visited, fields, persistedVariants);
            } catch (NoSuchFieldException e) {
                throw new Unresolved("Missing V2 field " + field);
            }
        }
    }

    static String pairType(java.lang.reflect.Type type) {
        if (type instanceof ParameterizedType pair && pair.getRawType() == Pair.class
                && Arrays.stream(pair.getActualTypeArguments()).noneMatch(arg -> ClassFiles.raw(arg) == Object.class)) {
            return typeName(type);
        }
        return null;
    }

    private static String typeName(java.lang.reflect.Type type) {
        if (type instanceof ParameterizedType generic) {
            return ClassFiles.raw(type).getName() + Arrays.stream(generic.getActualTypeArguments())
                    .map(ImageTypes::typeName).collect(java.util.stream.Collectors.joining(", ", "<", ">"));
        }
        return type.getTypeName();
    }
}
