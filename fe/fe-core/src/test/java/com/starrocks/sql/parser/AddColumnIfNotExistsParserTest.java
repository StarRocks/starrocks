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

package com.starrocks.sql.parser;

import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.AddColumnClause;
import com.starrocks.sql.ast.AddColumnsClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.ColumnPosition;
import com.starrocks.sql.ast.expression.StringLiteral;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AddColumnIfNotExistsParserTest {

    private static AlterTableStmt parse(String sql) {
        return (AlterTableStmt) SqlParser.parse(sql, new SessionVariable()).get(0);
    }

    @Test
    void testSingleColumnWithPositionDefaultAndRollup() {
        AddColumnClause clause = (AddColumnClause) parse(
                "ALTER TABLE t ADD COLUMN IF NOT EXISTS `NewColumn` INT NOT NULL DEFAULT '7' " +
                        "AFTER `OldColumn` TO r1 PROPERTIES ('timeout'='60')")
                .getAlterClauseList().get(0);
        assertTrue(clause.isIfNotExists());
        assertEquals("NewColumn", clause.getColumnDef().getName());
        assertFalse(clause.getColumnDef().isAllowNull());
        assertEquals("7", ((StringLiteral) clause.getColumnDef().getDefaultValueDef().expr).getStringValue());
        assertEquals("OldColumn", clause.getColPos().getLastCol());
        assertEquals("r1", clause.getRollupName());
        assertEquals("60", clause.getProperties().get("timeout"));
        assertFalse(clause.getPos().isZero());
    }

    @Test
    void testFirstAndUnpositionedColumns() {
        AddColumnClause first = (AddColumnClause) parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT FIRST")
                .getAlterClauseList().get(0);
        assertSame(ColumnPosition.FIRST, first.getColPos());
        AddColumnClause unpositioned = (AddColumnClause) parse("alter table t add column if not exists c int")
                .getAlterClauseList().get(0);
        assertTrue(unpositioned.isIfNotExists());
        assertNull(unpositioned.getColPos());
    }

    @Test
    void testMultipleColumns() {
        AddColumnsClause clause = (AddColumnsClause) parse(
                "ALTER TABLE t ADD COLUMN IF NOT EXISTS (c1 INT, c2 VARCHAR(20) DEFAULT 'value') IN r1")
                .getAlterClauseList().get(0);
        assertTrue(clause.isIfNotExists());
        assertEquals(List.of("c1", "c2"), clause.getColumnDefs().stream().map(c -> c.getName()).toList());
        assertEquals("r1", clause.getRollupName());
        assertEquals("value", ((StringLiteral) clause.getColumnDefs().get(1).getDefaultValueDef().expr).getStringValue());
    }

    @Test
    void testFlagIsLocalToEachClause() {
        AlterTableStmt stmt = parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS c1 INT, " +
                "ADD COLUMN c2 INT, ADD COLUMN IF NOT EXISTS (c3 INT, c4 INT), ADD COLUMN (c5 INT, c6 INT)");
        assertEquals(4, stmt.getAlterClauseList().size());
        assertTrue(((AddColumnClause) stmt.getAlterClauseList().get(0)).isIfNotExists());
        assertFalse(((AddColumnClause) stmt.getAlterClauseList().get(1)).isIfNotExists());
        assertTrue(((AddColumnsClause) stmt.getAlterClauseList().get(2)).isIfNotExists());
        assertFalse(((AddColumnsClause) stmt.getAlterClauseList().get(3)).isIfNotExists());
    }

    @Test
    void testLegacyConstructorsKeepStrictBehavior() {
        AddColumnClause single = (AddColumnClause) parse("ALTER TABLE t ADD COLUMN c INT")
                .getAlterClauseList().get(0);
        assertFalse(single.isIfNotExists());
        assertFalse(new AddColumnClause(single.getColumnDef(), null, null, null).isIfNotExists());
        assertFalse(new AddColumnClause(single.getColumnDef(), null, null, null, NodePosition.ZERO).isIfNotExists());
        AddColumnsClause multiple = (AddColumnsClause) parse("ALTER TABLE t ADD COLUMN (c1 INT, c2 INT)")
                .getAlterClauseList().get(0);
        assertFalse(multiple.isIfNotExists());
        assertFalse(new AddColumnsClause(multiple.getColumnDefs(), null, null).isIfNotExists());
        assertFalse(new AddColumnsClause(multiple.getColumnDefs(), null, null, NodePosition.ZERO).isIfNotExists());
    }

    @Test
    void testInvalidSyntaxAndExistingRestrictions() {
        assertThrows(ParsingException.class, () -> parse("ALTER TABLE t ADD IF NOT EXISTS COLUMN c INT"));
        assertThrows(ParsingException.class, () -> parse("ALTER TABLE t ADD COLUMN c INT IF NOT EXISTS"));
        assertThrows(ParsingException.class, () -> parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS ()"));
        assertThrows(ParsingException.class, () -> parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS c BIGINT AUTO_INCREMENT"));
        assertThrows(ParsingException.class, () -> parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS (c BIGINT AUTO_INCREMENT)"));
        assertThrows(ParsingException.class, () -> parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT AS (k + 1) FIRST"));
    }
}
