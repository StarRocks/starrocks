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

package com.starrocks.sql.analyzer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.Multimap;
import com.starrocks.catalog.TableName;
import com.starrocks.sql.ast.expression.SlotRef;

import java.util.List;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkElementIndex;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public class RelationFields {
    private final List<Field> allFields;

    // NOTE: sort fields by name to speedup resolve performance
    private final Multimap<String, Field> names;
    private final boolean resolveStruct;
    
    // Track if this RelationFields comes from FULL OUTER JOIN USING
    // Used to handle unqualified USING columns specially in resolveFields
    private final boolean fromFullOuterJoinUsing;

    public RelationFields(Field... fields) {
        this(ImmutableList.copyOf(fields));
    }

    public RelationFields(List<Field> fields) {
        this(fields, false);
    }
    
    public RelationFields(List<Field> fields, boolean fromFullOuterJoinUsing) {
        requireNonNull(fields, "fields is null");
        this.allFields = ImmutableList.copyOf(fields);
        this.resolveStruct = fields.stream().anyMatch(x -> x.getType().isStructType());
        this.fromFullOuterJoinUsing = fromFullOuterJoinUsing;
        if (!resolveStruct) {
            this.names = this.allFields.stream().collect(ImmutableListMultimap.toImmutableListMultimap(
                    x -> x.getName().toLowerCase(), x -> x));
        } else {
            this.names = null;
        }
    }
    
    public boolean isFromFullOuterJoinUsing() {
        return fromFullOuterJoinUsing;
    }

    /**
     * Gets the index of the specified field.
     */
    public int indexOf(Field field) {
        return allFields.indexOf(field);
    }

    /**
     * Gets the field at the specified index.
     */
    public Field getFieldByIndex(int fieldIndex) {
        checkElementIndex(fieldIndex, allFields.size(), "fieldIndex");
        return allFields.get(fieldIndex);
    }

    public List<Field> getAllFields() {
        return allFields;
    }

    public List<Field> getAllVisibleFields() {
        return allFields.stream().filter(Field::isVisible).collect(Collectors.toList());
    }

    /**
     * Gets the index of all columns matching the specified name
     */
    public List<Field> resolveFields(SlotRef name) {
        if (resolveStruct) {
            return dropArrayJoinShadowed(
                    allFields.stream().filter(x -> x.canResolve(name)).collect(Collectors.toList()));
        }
        // Resolve the slot based on column name first, then table name
        // For the case a table with thousands of columns, resolve by table name could not reduce the cardinality,
        // but resolve by column name first could reduce it a lot
        List<Field> resolved =
                names.get(name.getColumnName().toLowerCase()).stream().collect(ImmutableList.toImmutableList());
        
        if (name.getTblNameWithoutAnalyzed() == null) {
            // For unqualified column references in FULL OUTER JOIN USING scope,
            // only return unqualified fields to avoid ambiguity
            if (fromFullOuterJoinUsing && resolved.size() > 1) {
                return resolved.stream()
                        .filter(field -> field.getRelationAlias() == null)
                        .collect(toImmutableList());
            }
            return dropArrayJoinShadowed(resolved);
        } else {
            return dropArrayJoinShadowed(
                    resolved.stream().filter(input -> input.canResolve(name)).collect(toImmutableList()));
        }
    }

    // When a name matches both an ARRAY JOIN output and the left-side column it shadows, it means the
    // ARRAY JOIN output. A name that matches only the shadowed column (e.g. qualified with its table) keeps it.
    private static List<Field> dropArrayJoinShadowed(List<Field> resolved) {
        if (resolved.size() <= 1 || resolved.stream().noneMatch(Field::isShadowedByArrayJoin)) {
            return resolved;
        }
        List<Field> unshadowed =
                resolved.stream().filter(field -> !field.isShadowedByArrayJoin()).collect(toImmutableList());
        return unshadowed.isEmpty() ? resolved : unshadowed;
    }

    public RelationFields joinWith(RelationFields other) {
        List<Field> fields = ImmutableList.<Field>builder()
                .addAll(this.allFields)
                .addAll(other.allFields)
                .build();

        boolean preserveFlag = this.fromFullOuterJoinUsing || other.fromFullOuterJoinUsing;
        return new RelationFields(fields, preserveFlag);
    }

    public List<Field> resolveFieldsWithPrefix(TableName prefix) {
        return allFields.stream()
                .filter(input -> input.matchesPrefix(prefix))
                .collect(toImmutableList());
    }

    public int size() {
        return allFields.size();
    }

    @Override
    public String toString() {
        return allFields.toString();
    }
}
