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
package com.starrocks.connector.statistics;

/**
 * What a table version holds beyond the version ANALYZE read, as the table format's own history tells it: nothing,
 * only appended rows (and how many), or something else (an overwrite, a delete, an update, or no history to tell).
 * Only the format can tell: a row count alone cannot, since rows replaced one for one leave it unchanged.
 */
public final class TableChangesSince {
    public static final TableChangesSince UNKNOWN = new TableChangesSince(Kind.UNKNOWN, 0);
    public static final TableChangesSince UNCHANGED = new TableChangesSince(Kind.UNCHANGED, 0);

    private enum Kind {
        UNKNOWN,
        UNCHANGED,
        APPENDED
    }

    private final Kind kind;
    private final long appendedRows;

    private TableChangesSince(Kind kind, long appendedRows) {
        this.kind = kind;
        this.appendedRows = appendedRows;
    }

    /**
     * Only rows appended since ANALYZE, {@code rows} of them; {@link #UNCHANGED} when none.
     */
    public static TableChangesSince appended(long rows) {
        return rows <= 0 ? UNCHANGED : new TableChangesSince(Kind.APPENDED, rows);
    }

    public boolean isUnchanged() {
        return kind == Kind.UNCHANGED;
    }

    public boolean isUnknown() {
        return kind == Kind.UNKNOWN;
    }

    /**
     * The rows appended since ANALYZE; 0 unless {@link #appended} was reported.
     */
    public long appendedRows() {
        return appendedRows;
    }

    @Override
    public String toString() {
        return kind == Kind.APPENDED ? "APPENDED(" + appendedRows + ")" : kind.name();
    }
}
