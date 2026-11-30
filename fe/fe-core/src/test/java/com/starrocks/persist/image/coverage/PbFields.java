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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.Map;

final class PbFields {
    enum Action {
        GET, SET, ADD, PUT
    }

    record Accessor(Action action, FieldDescriptor field) {
    }

    private final ClassFiles classes;
    private final Map<String, Descriptor> descriptors = new HashMap<>();

    PbFields(ClassFiles classes) {
        this.classes = classes;
    }

    Descriptor descriptor(String owner) {
        String message = owner.endsWith("$Builder") ? owner.substring(0, owner.length() - 8) : owner;
        return descriptors.computeIfAbsent(message, this::readDescriptor);
    }

    private Descriptor readDescriptor(String owner) {
        Class<?> cls = classes.javaClass(owner);
        if (!Message.class.isAssignableFrom(cls)) {
            throw new ClassFiles.Unresolved("Not a generated protobuf message " + owner);
        }
        try {
            classes.node(owner);
            return (Descriptor) cls.getMethod("getDescriptor").invoke(null);
        } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
            throw new ClassFiles.Unresolved("No protobuf descriptor for " + owner);
        }
    }

    boolean isGeneratedMessage(String owner) {
        return owner.startsWith("com/starrocks/") && Message.class.isAssignableFrom(classes.javaClass(owner));
    }

    Accessor findAccessor(String owner, String name, int argumentCount) {
        String message = owner.endsWith("$Builder") ? owner.substring(0, owner.length() - 8) : owner;
        if (!isGeneratedMessage(message)) {
            return null;
        }
        Descriptor descriptor = descriptor(owner);
        Accessor match = null;
        for (FieldDescriptor field : descriptor.getFields()) {
            String suffix = javaSuffix(field.getName());
            Action action = action(name, suffix, argumentCount, field);
            if (action != null) {
                if (match != null) {
                    throw new ClassFiles.Unresolved("Ambiguous protobuf accessor " + owner + '#' + name);
                }
                match = new Accessor(action, field);
            }
        }
        return match;
    }

    // An empty message carries presence only.
    FieldDescriptor presenceOnlyField(String owner, String accessor) {
        if (!isGeneratedMessage(owner)) {
            return null;
        }
        for (FieldDescriptor field : descriptor(owner).getFields()) {
            if (!field.isRepeated() && field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                    && field.getMessageType().getFields().isEmpty()
                    && accessor.equals("has" + javaSuffix(field.getName()))) {
                return field;
            }
        }
        return null;
    }

    private static Action action(String name, String suffix, int argumentCount, FieldDescriptor field) {
        if (argumentCount == 0) {
            String getter = "get" + suffix + (field.isMapField() ? "Map" : field.isRepeated() ? "List" : "");
            if (name.equals(getter)) {
                return Action.GET;
            }
        }
        if (argumentCount == 1 && !field.isRepeated() && name.equals("set" + suffix)) {
            return Action.SET;
        }
        if (argumentCount == 1 && field.isRepeated() && !field.isMapField() && name.equals("get" + suffix)) {
            return Action.GET;
        }
        if (argumentCount == 1 && field.isRepeated() && !field.isMapField()
                && (name.equals("add" + suffix) || name.equals("addAll" + suffix))) {
            return Action.ADD;
        }
        if (field.isMapField() && (argumentCount == 1 && name.equals("putAll" + suffix)
                || argumentCount == 2 && name.equals("put" + suffix))) {
            return Action.PUT;
        }
        return null;
    }

    // Protoc capitalizes the letter following a separator or digit.
    private static String javaSuffix(String name) {
        StringBuilder result = new StringBuilder();
        boolean upper = true;
        for (char c : name.toCharArray()) {
            if (c == '_') {
                upper = true;
            } else {
                result.append(upper ? Character.toUpperCase(c) : c);
                upper = Character.isDigit(c);
            }
        }
        return result.toString();
    }
}
