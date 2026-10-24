# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""INSERT OVERWRITE and INSERT ... WITH LABEL, run against StarRocks."""

import uuid

from sqlalchemy import Column, Integer, Table, exc, insert, literal, select, text
from sqlalchemy.testing import eq_, expect_raises_message, fixtures


class InsertOverwriteAndLabelTest(fixtures.TablesTest):
    __backend__ = True
    __only_on__ = "starrocks"

    @classmethod
    def define_tables(cls, metadata):
        Table("overwrite_target", metadata, Column("id", Integer, primary_key=True, autoincrement=False))

    @staticmethod
    def _loads_labelled(connection, label):
        return connection.execute(
            text("SELECT COUNT(*) FROM information_schema.loads WHERE label = :label"), {"label": label}
        ).scalar()

    def test_overwrite_replaces_existing_rows(self, connection):
        target = self.tables.overwrite_target
        connection.execute(insert(target).values(id=1))
        connection.execute(insert(target).values(id=2).with_dialect_options(starrocks_overwrite=True))
        eq_(connection.execute(select(target.c.id)).all(), [(2,)])

    def test_overwrite_from_select(self, connection):
        target = self.tables.overwrite_target
        connection.execute(insert(target).values(id=1))
        connection.execute(
            insert(target).from_select(["id"], select(literal(5))).with_dialect_options(starrocks_overwrite=True)
        )
        eq_(connection.execute(select(target.c.id)).all(), [(5,)])

    def test_label_names_the_load_job(self, connection):
        target = self.tables.overwrite_target
        label = f"sqla_label_{uuid.uuid4().hex}"
        connection.execute(insert(target).values(id=3).with_dialect_options(starrocks_label=label))
        loads = connection.execute(
            text("SELECT label FROM information_schema.loads WHERE label = :label"), {"label": label}
        ).all()
        eq_(loads, [(label,)])

    def test_a_label_holding_a_backquote_is_refused_since_starrocks_renames_it(self, connection):
        target = self.tables.overwrite_target
        label = f"sqla_label_{uuid.uuid4().hex}"
        connection.exec_driver_sql(f"INSERT INTO overwrite_target WITH LABEL `{label}``q` VALUES (9)")
        eq_((self._loads_labelled(connection, f"{label}`q"), self._loads_labelled(connection, f"{label}q")), (0, 1))
        with expect_raises_message(exc.CompileError, "starrocks_label must be 1 to 128 ASCII letters"):
            connection.execute(insert(target).values(id=3).with_dialect_options(starrocks_label=f"{label}`r"))

    def test_reused_label_is_rejected_by_server(self, connection):
        target = self.tables.overwrite_target
        label = f"sqla_label_{uuid.uuid4().hex}"
        connection.execute(insert(target).values(id=3).with_dialect_options(starrocks_label=label))
        with expect_raises_message(exc.DBAPIError, "has already been used"):
            connection.execute(insert(target).values(id=4).with_dialect_options(starrocks_label=label))
