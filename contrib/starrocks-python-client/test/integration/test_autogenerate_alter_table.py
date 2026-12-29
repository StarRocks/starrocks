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

"""
Integration tests for StarRocks ALTER TABLE comparison logic.

GOAL: Test the end-to-end flow of:
1. Reflecting real StarRocks table structure
2. Comparing with target metadata
3. Generating correct ALTER TABLE operations

This verifies that our comparison logic works with real StarRocks reflection data,
not just mocked objects.

TEST SCOPE:
- Focus on the 5 core comparison scenarios
- Verify reflection + comparison accuracy
- NOT testing actual ALTER execution (some operations aren't supported)

These tests require a real StarRocks database connection.
Set STARROCKS_URL environment variable to run these tests.

Example: STARROCKS_URL=starrocks://user:pass@localhost:9030/test_db
"""

import logging
import textwrap
from typing import Optional
from unittest.mock import Mock

from alembic.autogenerate import comparators
from alembic.operations.ops import ModifyTableOps, UpgradeOps
import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.engine import Engine

from starrocks.alembic.compare import compare_starrocks_table
from starrocks.common.params import AlterTableEnablement, TableInfoKeyWithPrefix
from starrocks.common.types import PartitionType, SystemRunMode
from starrocks.engine.interfaces import ReflectedPartitionInfo
<<<<<<< HEAD
from test.conftest_sr import create_test_engine, test_default_schema
from test import test_utils
=======
from test.util import (
    STATISTIC_AUTO_COLLECT_PROPERTY_MISSING,
    STATISTIC_COLLECT_PROPERTY_MISSING,
    normalize_sql,
)

>>>>>>> d60cd40 ([BugFix] Python SQLAlchemy Dialect - Stop Alembic from generating property ALTERs from hardcoded defaults (3/8) (#85264))

logger = logging.getLogger(__name__)


@pytest.mark.integration
class TestAlterTableIntegration:
    """
    Integration tests for ALTER TABLE comparison logic.

    Tests table options in StarRocks CREATE TABLE grammar order:
    - Engine changes (not supported, logged as error)
    - Key changes (not supported, logged as error)
    - Comment changes (handled by Alembic built-in), but we should check it
    - Partition changes (not supported, logged as error)
    - Distribution changes detection
    - Order by changes detection
    - Properties changes detection (most common)
    - No changes detection (normalization testing)
    - Multiple changes detection (comprehensive scenario)

    Uses real reflected table data instead of mocks.
    """

    engine: Engine
    test_schema: Optional[str]

    @classmethod
    def setup_class(cls) -> None:
        """Set up test class with StarRocks connection."""
        cls.engine = create_test_engine()
        cls.test_schema = test_default_schema

        # Create test schema if it doesn't exist
        with cls.engine.connect() as conn:
            try:
                conn.exec_driver_sql(f"CREATE DATABASE IF NOT EXISTS {cls.test_schema}")
                conn.commit()
            except Exception as e:
                pytest.skip(f"Could not create test schema: {e}")

    @classmethod
    def teardown_class(cls) -> None:
        """Clean up test resources."""
        with cls.engine.connect() as conn:
            try:
                # Clean up test tables from default database
                result = conn.exec_driver_sql("SHOW TABLES")
                for row in result:
                    table_name = row[0]

                    conn.exec_driver_sql(f"DROP TABLE IF EXISTS {table_name}")
                conn.commit()
            except Exception:
                pass  # Ignore cleanup errors
        cls.engine.dispose()

    def _get_full_table_name(self, table_name: str) -> str:
        return f"{self.test_schema}.{table_name}" if self.test_schema else table_name

    def _setup_autogen_context(self) -> Mock:
        """Helper to create AutogenContext for testing."""
        from alembic.autogenerate.api import AutogenContext
        from sqlalchemy import inspect
        autogen_context = Mock(spec=AutogenContext)
        autogen_context.dialect = self.engine.dialect
        autogen_context.inspector = inspect(self.engine)
        return autogen_context

    def test_table_comment_change_detection(self) -> None:
        """
        Test: Table comment change detection from one value to another.
        """
        table_name = "test_comment_change"
        with self.engine.connect() as conn:
            conn.exec_driver_sql(
                f"""CREATE TABLE {self._get_full_table_name(table_name)} (id INT)
                COMMENT 'old comment'
                PROPERTIES("replication_num" = "1")"""
            )
            conn.commit()
            try:
                metadata_db = MetaData()
                reflected_table = Table(table_name, metadata_db, autoload_with=self.engine, schema=self.test_schema)
                assert reflected_table.comment == 'old comment'

                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    comment='new comment',
                    schema=self.test_schema,
                    starrocks_properties={"replication_num": "1"}
                )

                autogen_context = self._setup_autogen_context()
                modify_table_ops = ModifyTableOps(table_name, [], schema=self.test_schema)

                # Call the table comparator dispatcher which includes comment comparison
                comparators.dispatch("table")(
                    autogen_context,
                    modify_table_ops,
                    self.test_schema,
                    table_name,
                    reflected_table,
                    target_table
                )

                result = modify_table_ops.ops

                assert len(result) == 1
                op = result[0]
                # Alembic uses CreateTableCommentOp for comment changes
                from alembic.operations.ops import CreateTableCommentOp
                assert isinstance(op, CreateTableCommentOp)
                logger.debug(f"op of comment change: {op!r}")
                assert op.table_name == table_name
                assert op.comment == 'new comment'
                assert op.existing_comment == 'old comment'
            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self._get_full_table_name(table_name)}")
                conn.commit()

    def test_table_comment_addition_detection(self) -> None:
        """
        Test: Table comment addition (from no comment to having one).
        """
        table_name = "test_comment_addition"
        with self.engine.connect() as conn:
            conn.exec_driver_sql(f"CREATE TABLE {self._get_full_table_name(table_name)} (id INT) PROPERTIES(\"replication_num\" = \"1\")")
            conn.commit()
            try:
                metadata_db = MetaData()
                reflected_table = Table(table_name, metadata_db, autoload_with=self.engine, schema=self.test_schema)
                assert reflected_table.comment is None

                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    comment='new comment',
                    schema=self.test_schema,
                    starrocks_properties={"replication_num": "1"}
                )

                autogen_context = self._setup_autogen_context()
                modify_table_ops = ModifyTableOps(table_name, [], schema=self.test_schema)

                # Call the table comparator dispatcher which includes comment comparison
                comparators.dispatch("table")(
                    autogen_context,
                    modify_table_ops,
                    self.test_schema,
                    table_name,
                    reflected_table,
                    target_table
                )

                result = modify_table_ops.ops

                assert len(result) == 1
                op = result[0]
                from alembic.operations.ops import CreateTableCommentOp
                assert isinstance(op, CreateTableCommentOp)
                assert op.table_name == table_name
                assert op.comment == 'new comment'
                assert op.existing_comment is None
            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self._get_full_table_name(table_name)}")
                conn.commit()

    def test_table_comment_removal_detection(self) -> None:
        """
        Test: Table comment removal.
        """
        table_name = "test_comment_removal"
        with self.engine.connect() as conn:
            conn.exec_driver_sql(
                f"""CREATE TABLE {self._get_full_table_name(table_name)} (id INT)
                COMMENT 'old comment'
                PROPERTIES("replication_num" = "1")"""
            )
            conn.commit()
            try:
                metadata_db = MetaData()
                reflected_table = Table(table_name, metadata_db, autoload_with=self.engine, schema=self.test_schema)
                assert reflected_table.comment == 'old comment'

                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    comment=None,
                    schema=self.test_schema,
                    starrocks_properties={"replication_num": "1"}
                )

                autogen_context = self._setup_autogen_context()
                modify_table_ops = ModifyTableOps(table_name, [], schema=self.test_schema)

                # Call the table comparator dispatcher which includes comment comparison
                comparators.dispatch("table")(
                    autogen_context,
                    modify_table_ops,
                    self.test_schema,
                    table_name,
                    reflected_table,
                    target_table
                )

                result = modify_table_ops.ops

                assert len(result) == 1
                op = result[0]
                from alembic.operations.ops import DropTableCommentOp
                assert isinstance(op, DropTableCommentOp)
                assert op.table_name == table_name
                assert op.existing_comment == 'old comment'
            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self._get_full_table_name(table_name)}")
                conn.commit()

    def test_table_comment_no_change_detection(self) -> None:
        """
        Test: No change in table comment.
        """
        table_name = "test_comment_no_change"
        with self.engine.connect() as conn:
            conn.exec_driver_sql(
                f"""CREATE TABLE {self._get_full_table_name(table_name)} (id INT)
                COMMENT 'same comment'
                PROPERTIES("replication_num" = "1")"""
            )
            conn.commit()
            try:
                metadata_db = MetaData()
                reflected_table = Table(table_name, metadata_db, autoload_with=self.engine, schema=self.test_schema)
                assert reflected_table.comment == 'same comment'

                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    comment='same comment',
                    schema=self.test_schema,
                    starrocks_PROPERTIES={"replication_num": "1"}
                )

                autogen_context = self._setup_autogen_context()
                modify_table_ops = ModifyTableOps(table_name, [], schema=self.test_schema)

                # Call the table comparator dispatcher which includes comment comparison
                comparators.dispatch("table")(
                    autogen_context,
                    modify_table_ops,
                    self.test_schema,
                    table_name,
                    reflected_table,
                    target_table
                )

                result = modify_table_ops.ops

                assert len(result) == 0
            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self._get_full_table_name(table_name)}")
                conn.commit()

    def test_distribution_change_detection(self) -> None:
        """
        Test: Distribution change detection with real reflection.

        Scenario (distribution changes):
        - Changed: distribution from HASH(id) BUCKETS 4 to HASH(user_id) BUCKETS 8
        - No change: properties remain the same
        - Expected: 1 AlterTableDistributionOp generated
        """
        table_name = "test_distribution_change"

        with self.engine.connect() as conn:
            # Create table with initial distribution
            full_table_name = self._get_full_table_name(table_name)
            conn.exec_driver_sql(f"""
                CREATE TABLE {full_table_name} (
                    id INT,
                    user_id INT
                )
                DISTRIBUTED BY HASH(id) BUCKETS 4
                PROPERTIES ("replication_num" = "1")
            """)
            conn.commit()

            try:
                # Reflect actual table
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db,
                    autoload_with=self.engine,
                    schema=self.test_schema
                )

                # Target: different distribution
                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    Column('user_id', Integer),
                    **{
                        "starrocks_DISTRIBUTED_BY": "HASH(user_id) BUCKETS 8",
                        "starrocks_PROPERTIES": {"replication_num": "1"}
                    },
                    schema=self.test_schema
                )

                # Compare
                autogen_context = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                result = upgrade_ops.ops

                # Should detect distribution change
                assert len(result) == 1
                from starrocks.alembic.ops import AlterTableDistributionOp
                op: AlterTableDistributionOp = result[0]
                assert isinstance(op, AlterTableDistributionOp)
                assert op.table_name == table_name
                assert op.distribution_method == "HASH(user_id)"
                assert op.buckets == 8

            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")
                conn.commit()

    def test_partition_change_detection(self) -> None:
        """
        Test: Partition change detection with real reflection.

        Scenario (partition changes):
        - Changed: from RANGE partition by from_unixtime(dt) to RANGE partition by dt with one partition.
        - Expected: 1 AlterTablePartitionOp generated.
        """
        table_name = "test_partition_change"

        with self.engine.connect() as conn:
            # Create table with no partitioning initially
            conn.exec_driver_sql(textwrap.dedent(f"""
                CREATE TABLE {table_name} (
                    id INT,
                    dt INT
                )
                PARTITION BY RANGE( from_unixtime(dt ) ) (
                    PARTITION p1 VALUES [('2023-01-01'), ('2023-02-01'))
                )
                DISTRIBUTED BY HASH(id) BUCKETS 4
                PROPERTIES ("replication_num" = "1")
            """))
            conn.commit()

            try:
                # Reflect actual table
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db,
                    autoload_with=self.engine,
                    schema=self.test_schema
                )
                partition_info = reflected_table.kwargs.get(TableInfoKeyWithPrefix.PARTITION_BY)
                assert partition_info is not None and isinstance(partition_info, ReflectedPartitionInfo)
                assert partition_info.type == PartitionType.RANGE
                assert test_utils.normalize_sql(partition_info.partition_method) == "RANGE(from_unixtime(dt))"
                assert test_utils.normalize_sql(partition_info.pre_created_partitions) \
                    == test_utils.normalize_sql("(PARTITION p1 VALUES [('2023-01-01 00:00:00'), ('2023-02-01 00:00:00')))")

                # Target: add RANGE partition
                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    Column('dt', Integer), # Use int for date column in metadata for simplicity
                    **{
                        "starrocks_partition_by": "RANGE(dt) (PARTITION p1 VALUES [('2025-01-01'), ('2025-02-01')))",
                        "starrocks_distributed_by": "HASH(id) BUCKETS 4",
                        "starrocks_properties": {"replication_num": "1"},
                    },
                    schema=self.test_schema
                )

                # Compare
                AlterTableEnablement.PARTITION_BY = True  # Enable partition comparison
                autogen_context = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                result = upgrade_ops.ops
                AlterTableEnablement.PARTITION_BY = False  # Disable back to default

                # Should detect partition change
                assert len(result) == 1
                from starrocks.alembic.ops import AlterTablePartitionOp
                op: AlterTablePartitionOp = result[0]
                assert isinstance(op, AlterTablePartitionOp)
                assert op.table_name == table_name
                assert op.partition_method == "RANGE(dt)"
            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")
                conn.commit()

    def test_order_by_addition_detection(self) -> None:
        """
        Test: ORDER BY addition detection with real reflection.

        Scenario (order by changes):
        - Added: ORDER BY created_at (was not present before)
        - No change: distribution and properties remain the same
        - Expected: 1 AlterTableOrderOp generated
        """
        table_name = "test_order_addition"

        with self.engine.connect() as conn:
            # Create table without ORDER BY
            conn.exec_driver_sql(f"""
                CREATE TABLE {self.test_schema}.{table_name} (
                    id INT,
                    created_at DATETIME
                )
                DISTRIBUTED BY HASH(id)
                PROPERTIES ("replication_num" = "1")
            """)
            conn.commit()

            try:
                # Reflect actual table
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db,
                    autoload_with=self.engine,
                    schema=self.test_schema
                )

                # Target: add ORDER BY
                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    Column('created_at', String),  # Simplified type for test
                    **{
                        "starrocks_distributed_by": "HASH(id)",
                        "starrocks_order_by": "created_at",
                        "starrocks_properties": {"replication_num": "1"}
                    },
                    schema=self.test_schema
                )

                # Compare
                autogen_context = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                result = upgrade_ops.ops

                # Should detect ORDER BY addition
                assert len(result) == 1
                from starrocks.alembic.ops import AlterTableOrderOp
                op = result[0]
                assert isinstance(op, AlterTableOrderOp)
                assert op.order_by == "created_at"

            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")
                conn.commit()

    def test_properties_change_detection(self) -> None:
        """
        Test: Properties change detection with real reflection.

        Scenario (properties changes):
        - Changed: replication_num from "1" to "2"
        - Added: storage_medium = "SSD"
        - Expected: 1 AlterTablePropertiesOp generated
        """
        table_name = "test_properties_change"

        with self.engine.connect() as conn:
            # Create table with initial properties
            full_table_name: str = self._get_full_table_name(table_name)
            conn.exec_driver_sql(f"""
                CREATE TABLE {full_table_name} (
                    id INT,
                    name VARCHAR(50)
                )
                DISTRIBUTED BY HASH(id)
                PROPERTIES ("replication_num" = "1")
            """)
            conn.commit()

            try:
                # Reflect actual table from database
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db,
                    autoload_with=self.engine,  # the table will directly be reflected from the database
                    schema=self.test_schema
                )

                # Define target state with different properties
                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    Column('name', String(50)),
                    **{
                        "starrocks_distributed_by": "HASH(id)",
                        "starrocks_order_by": ["id", "name"],
                        "starrocks_properties": {
                            "replication_num": "2",  # Changed
                            "storage_medium": "SSD"  # Added
                        }
                    },
                    schema=self.test_schema
                )

                # Debug: log what was reflected
                logger.info("=== REFLECTED TABLE INFO ===")
                logger.info("reflected_table.kwargs (dict): %s", dict(reflected_table.kwargs))
                logger.info("target_table.kwargs (dict): %s", dict(target_table.kwargs))

                # Check if properties are in the expected location
                reflected_props: dict = reflected_table.kwargs.get(TableInfoKeyWithPrefix.PROPERTIES, {})
                target_props: dict = target_table.kwargs.get(TableInfoKeyWithPrefix.PROPERTIES, {})
                logger.info("reflected_props: %s", reflected_props)
                logger.info("target_props: %s", target_props)

                # Compare and verify
                autogen_context: Mock = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                result = upgrade_ops.ops

                # Debug: log operations generated
                logger.info("=== OPERATIONS GENERATED ===")
                for i, op in enumerate(result):
                    logger.info("%d: %s - %s", i, type(op).__name__, op.__dict__)

                # Should detect properties change
                assert len(result) == 1
                from starrocks.alembic.ops import AlterTablePropertiesOp
                op: AlterTablePropertiesOp = result[0]
                assert isinstance(op, AlterTablePropertiesOp)
                assert op.table_name == table_name
                assert op.schema == self.test_schema
                if self.engine.dialect.run_mode == SystemRunMode.SHARED_DATA:
                    assert "default.replication_num" in op.properties
                else:
                    assert op.properties == {"default.replication_num": "2", "default.storage_medium": "SSD"}

            finally:
                # Clean up
                full_table_name: str = self._get_full_table_name(table_name)
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {full_table_name}")
                conn.commit()

    def test_no_changes_detection(self) -> None:
        """
        Test: No changes detection with real reflection.

        Scenario (normalization testing):
        - No change: distribution, properties match exactly (after normalization)
        - Backticks and format differences should be ignored
        - Expected: 0 operations generated
        """
        table_name = "test_no_changes"

        with self.engine.connect() as conn:
            # Create table
            conn.exec_driver_sql(f"""
                CREATE TABLE {self.test_schema}.{table_name} (
                    id INT,
                    name VARCHAR(50)
                )
                DISTRIBUTED BY HASH(id) BUCKETS 8
                PROPERTIES ("replication_num" = "1")
            """)
            conn.commit()

            try:
                # Reflect actual table
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db,
                    autoload_with=self.engine,
                    schema=self.test_schema
                )

                # For true no-change test, we should match what user would write
                # that results in the same logical structure
                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    Column('name', String(50)),
                    **{
                        # Use normalized format (without backticks) - should be equivalent
                        "starrocks_distributed_by": "HASH(id)   BUCKETS    8",
                        # Only specify non-default properties that user cares about
                        "starrocks_properties": {"replication_num": "1"}
                    },
                    schema=self.test_schema
                )

                # Debug: log what was reflected
                logger.info("=== REFLECTED TABLE INFO ===")
                logger.info("reflected_table.kwargs (dict): %s", dict(reflected_table.kwargs))
                logger.info("target_table.kwargs (dict): %s", dict(target_table.kwargs))

                # Compare
                autogen_context = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                result = upgrade_ops.ops

                # Debug: log operations generated
                logger.info("=== OPERATIONS GENERATED ===")
                for i, op in enumerate(result):
                    logger.info("%d: %s - %s", i, type(op).__name__, op.__dict__)

                # Should detect NO changes
                assert len(result) == 0, f"Expected no changes, but got: {result}"

            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")
                conn.commit()

    @pytest.mark.parametrize("db_bucket_size", [None, "2147483648"], ids=["server_default", "explicit_2gib"])
    def test_random_bucket_size_not_reset_when_unmanaged(self, db_bucket_size: Optional[str]) -> None:
        """
        Test: an unmanaged bucket_size on a RANDOM table is left alone.

        The default bucket_size is the FE config default_automatic_bucket_size, which is
        4294967296 before StarRocks 4.0 and 1073741824 from 4.0 (#63168). A model that
        omits bucket_size must not get an ALTER resetting it to a hardcoded default.
        - server_default: the table takes the FE default. Only guards 4.0+, since on 3.x the
          default matches the hardcoded 4294967296.
        - explicit_2gib: the table is created with a non-default bucket_size the model omits.
          Guards every version.
        - Expected: 0 operations generated, on any version
        """
        table_name = "test_random_bucket_size"
        bucket_size_prop = f', "bucket_size" = "{db_bucket_size}"' if db_bucket_size else ""

        with self.engine.connect() as conn:
            conn.exec_driver_sql(f"""
                CREATE TABLE {self.test_schema}.{table_name} (
                    id INT,
                    name VARCHAR(50)
                )
                DUPLICATE KEY(id)
                DISTRIBUTED BY RANDOM
                PROPERTIES ("replication_num" = "1"{bucket_size_prop})
            """)
            conn.commit()

            try:
                reflected_table = Table(
                    table_name, MetaData(),
                    autoload_with=self.engine,
                    schema=self.test_schema
                )
                reflected_bucket_size = reflected_table.dialect_options["starrocks"]["properties"].get("bucket_size")
                logger.info("reflected bucket_size: %s", reflected_bucket_size)
                if db_bucket_size:
                    assert reflected_bucket_size == db_bucket_size

                target_table = Table(
                    table_name, MetaData(),
                    Column('id', Integer),
                    Column('name', String(50)),
                    **{
                        "starrocks_duplicate_key": "id",
                        "starrocks_distributed_by": "RANDOM",
                        "starrocks_properties": {"replication_num": "1"}
                    },
                    schema=self.test_schema
                )

                autogen_context = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                assert upgrade_ops.ops == [], f"Expected no changes, but got: {upgrade_ops.ops}"

            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")
                conn.commit()

<<<<<<< HEAD
    def test_multiple_changes_detection(self) -> None:
=======
    @testing.combinations(
        ("to_2gib", "2147483648", True), ("stays_zero", "0", False),
        argnames="meta_bucket_size, expect_change", id_="iaa",
    )
    def test_random_zero_bucket_size_compared(self, connection, meta_bucket_size: str, expect_change: bool) -> None:
        """
        Test: a RANDOM table with bucket_size 0 is still compared against the model.

        StarRocks accepts bucket_size 0 but does not report it (only positive sizes are), so
        the reflected table has no bucket_size. That must read as 0, not as a property the
        table cannot hold.
        - to_2gib: the model sets 2 GiB, so an ALTER is generated.
        - stays_zero: the model sets 0, so nothing is generated.
        """
        table_name = "test_random_zero_bucket_size"

        connection.exec_driver_sql(f"""
            CREATE TABLE {self.test_schema}.{table_name} (
                id INT,
                name VARCHAR(50)
            )
            DUPLICATE KEY(id)
            DISTRIBUTED BY RANDOM
            PROPERTIES ("replication_num" = "1", "bucket_size" = "0")
        """)

        try:
            reflected_table = Table(
                table_name, MetaData(),
                autoload_with=connection,
                schema=self.test_schema
            )
            assert "bucket_size" not in reflected_table.dialect_options["starrocks"]["properties"]

            target_table = Table(
                table_name, MetaData(),
                Column('id', Integer),
                Column('name', String(50)),
                **{
                    "starrocks_duplicate_key": "id",
                    "starrocks_distributed_by": "RANDOM",
                    "starrocks_properties": {"replication_num": "1", "bucket_size": meta_bucket_size}
                },
                schema=self.test_schema
            )

            autogen_context = self._setup_autogen_context(connection)
            upgrade_ops = UpgradeOps()
            compare_starrocks_table(
                autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
            )
            if not expect_change:
                assert upgrade_ops.ops == [], f"Expected no changes, but got: {upgrade_ops.ops}"
                return

            assert len(upgrade_ops.ops) == 1
            from starrocks.alembic.ops import AlterTablePropertiesOp
            op = upgrade_ops.ops[0]
            assert isinstance(op, AlterTablePropertiesOp)
            assert op.properties == {"bucket_size": meta_bucket_size}

            connection.exec_driver_sql(f"ALTER TABLE {self.test_schema}.{table_name} "
                                       f"SET ('bucket_size' = '{meta_bucket_size}')")
            reflected_table = Table(
                table_name, MetaData(),
                autoload_with=connection,
                schema=self.test_schema
            )
            assert reflected_table.dialect_options["starrocks"]["properties"]["bucket_size"] == meta_bucket_size

        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")

    def test_multiple_changes_detection(self, connection) -> None:
>>>>>>> d60cd40 ([BugFix] Python SQLAlchemy Dialect - Stop Alembic from generating property ALTERs from hardcoded defaults (3/8) (#85264))
        """
        Test: Multiple changes detection with real reflection.

        Scenario (comprehensive changes in grammar order):
        - Changed: distribution from HASH(id) BUCKETS 4 to RANDOM BUCKETS 8
        - Added: ORDER BY id
        - Changed: properties replication_num from "1" to "2"
        - Added: properties storage_medium = "SSD"
        - Expected: 3 operations (AlterTableDistributionOp, AlterTableOrderOp, AlterTablePropertiesOp)
        """
        table_name = "test_multiple_changes"

        with self.engine.connect() as conn:
            # Create table with baseline state
            conn.exec_driver_sql(f"""
                CREATE TABLE {self.test_schema}.{table_name} (
                    id INT,
                    user_id INT
                )
                DISTRIBUTED BY HASH(id) BUCKETS 4
                PROPERTIES ("replication_num" = "1")
            """)
            conn.commit()

            try:
                # Reflect actual table
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db,
                    autoload_with=self.engine,
                    schema=self.test_schema
                )

                # Target: multiple changes
                metadata_target = MetaData()
                target_table = Table(
                    table_name, metadata_target,
                    Column('id', Integer),
                    Column('user_id', Integer),
                    **{
                        "starrocks_DISTRIBUTED_BY": "RANDOM BUCKETS 8",  # Changed
                        "starrocks_ORDER_BY": "id",  # Added
                        "starrocks_PROPERTIES": {  # Changed
                            "replication_num": "2",
                            "storage_medium": "SSD"
                        }
                    },
                    schema=self.test_schema
                )

                # Compare
                autogen_context: Mock = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name, reflected_table, target_table
                )
                result = upgrade_ops.ops

                # Should detect 3 changes
                assert len(result) == 3

                from starrocks.alembic.ops import AlterTableDistributionOp, AlterTableOrderOp, AlterTablePropertiesOp
                # op_types: list = [type(op) for op in result]
                distribution_op: AlterTableDistributionOp = result[0]
                assert distribution_op.distribution_method == "RANDOM"
                assert distribution_op.buckets == 8
                order_op: AlterTableOrderOp = result[1]
                assert order_op.order_by == "id"
                properties_op: AlterTablePropertiesOp = result[2]
                if self.engine.dialect.run_mode == SystemRunMode.SHARED_DATA:
                    assert "default.replication_num" in properties_op.properties
                else:
                    assert properties_op.properties == {"default.replication_num": "2", "default.storage_medium": "SSD"}

            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {self.test_schema}.{table_name}")
                conn.commit()


@pytest.mark.integration
class TestEnableStatisticCollectOnFirstLoadIntegration:
    """End-to-end tests for the `enable_statistic_collect_on_first_load` property.

    StarRocks only records this property in information_schema.tables_config when it is set
    to a falsy value; a truthy (or unset) value is never reported. These tests use real
    reflection to verify that:
      - setting it true in the model produces no phantom diff (the reported bug), and
      - leaving it unmanaged in the model never triggers a spurious reset, even when the
        database value is false.
    """

    PROP = "enable_statistic_collect_on_first_load"
    engine: Engine
    test_schema: Optional[str]

    @classmethod
    def setup_class(cls) -> None:
        cls.engine = create_test_engine()
        cls.test_schema = test_default_schema
        with cls.engine.connect() as conn:
            conn.exec_driver_sql(f"CREATE DATABASE IF NOT EXISTS {cls.test_schema}")
            conn.commit()

    @classmethod
    def teardown_class(cls) -> None:
        cls.engine.dispose()

    def _setup_autogen_context(self) -> Mock:
        from alembic.autogenerate.api import AutogenContext
        from sqlalchemy import inspect
        autogen_context = Mock(spec=AutogenContext)
        autogen_context.dialect = self.engine.dialect
        autogen_context.inspector = inspect(self.engine)
        return autogen_context

    def _ops_for(self, table_name: str, db_value: Optional[str], meta_props: dict):
        """Create a table with the property set to ``db_value`` (or unset when None),
        reflect it, compare against a target with ``meta_props``, and return the ops.
        """
        full = f"{self.test_schema}.{table_name}"
        with self.engine.connect() as conn:
            conn.exec_driver_sql(f"DROP TABLE IF EXISTS {full}")
            db_props = '"replication_num" = "1"'
            if db_value is not None:
                db_props += f', "{self.PROP}" = "{db_value}"'
            conn.exec_driver_sql(
                f"CREATE TABLE {full} (id INT) DISTRIBUTED BY HASH(id) PROPERTIES ({db_props})"
            )
            conn.commit()
            try:
                metadata_db = MetaData()
                reflected_table = Table(
                    table_name, metadata_db, autoload_with=self.engine, schema=self.test_schema
                )
                metadata_target = MetaData()
                target_props = {"replication_num": "1", **meta_props}
                target_table = Table(
                    table_name, metadata_target,
                    Column("id", Integer),
                    schema=self.test_schema,
                    starrocks_distributed_by="HASH(id)",
                    starrocks_properties=target_props,
                )
                autogen_context = self._setup_autogen_context()
                upgrade_ops = UpgradeOps()
                compare_starrocks_table(
                    autogen_context, upgrade_ops, self.test_schema, table_name,
                    reflected_table, target_table,
                )
                return upgrade_ops.ops
            finally:
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {full}")
                conn.commit()

    def test_meta_true_db_true_no_phantom_diff(self):
        """The reported bug: model sets true, DB has it true (so it is not reported)."""
        ops = self._ops_for("stat_true_true", db_value="true", meta_props={self.PROP: "true"})
        assert len(ops) == 0, f"Unexpected phantom diff: {[type(o).__name__ for o in ops]}"

    def test_meta_absent_db_false_no_implicit_reset(self):
        """DB has it false but the model does not manage it -> no spurious reset."""
        ops = self._ops_for("stat_absent_false", db_value="false", meta_props={})
        assert len(ops) == 0, f"Unexpected implicit reset: {[type(o).__name__ for o in ops]}"

    def test_meta_false_db_false_no_change(self):
        """Both sides false -> no change."""
        ops = self._ops_for("stat_false_false", db_value="false", meta_props={self.PROP: "false"})
        assert len(ops) == 0, f"Unexpected diff: {[type(o).__name__ for o in ops]}"

    def test_meta_true_db_false_detects_change(self):
        """Model wants true while DB has it false -> a real change is detected."""
        from starrocks.alembic.ops import AlterTablePropertiesOp
        ops = self._ops_for("stat_true_false", db_value="false", meta_props={self.PROP: "true"})
        prop_ops = [o for o in ops if isinstance(o, AlterTablePropertiesOp)]
        assert len(prop_ops) == 1
        assert prop_ops[0].properties.get(self.PROP) == "true"


class EnableStatisticAutoCollectIntegrationTest(fixtures.TestBase):
    """End-to-end tests for the `enable_statistic_auto_collect` property (StarRocks 4.0.17+ and 4.1.7+).

    StarRocks only reports it when it is false (OlapTable.getProperties), so a table that has
    it true, set or by default, reflects without it. That must compare as true.
    """

    PROP = "enable_statistic_auto_collect"

    __backend__ = True
    __only_on__ = "starrocks"
    __requires__ = ("sqlalchemy_2",)

    @classmethod
    def setup_test_class(cls):
        """Tables are named with the worker's database, so parallel workers stay apart."""
        cls.test_schema = config.db.url.database

    _setup_autogen_context = EnableStatisticCollectOnFirstLoadIntegrationTest._setup_autogen_context
    _ops_for = EnableStatisticCollectOnFirstLoadIntegrationTest._ops_for

    @STATISTIC_AUTO_COLLECT_PROPERTY_MISSING
    @testing.combinations(
        ("set_true", "true", "true", None),
        ("default_true", None, "true", None),
        ("both_false", "false", "false", None),
        ("unmanaged_false", "false", None, None),
        ("false_to_true", "false", "true", "true"),
        ("default_to_false", None, "false", "false"),
        argnames="db_value, meta_value, expected_value",
        id_="iaaa",
    )
    def test_unreported_true_compared_as_true(self, connection, db_value, meta_value, expected_value):
        """Only a model value that differs from the table's, read as true when unreported, gives an ALTER.

        Unannotated: on SQLAlchemy 1.4 the skip decorator rebuilds the signature and cannot
        parse annotations.
        """
        from starrocks.alembic.ops import AlterTablePropertiesOp

        meta_props = {self.PROP: meta_value} if meta_value is not None else {}
        ops = self._ops_for(connection, "stat_auto_collect", db_value=db_value, meta_props=meta_props)
        if expected_value is None:
            assert ops == [], f"Unexpected diff: {[getattr(o, 'properties', o) for o in ops]}"
            return
        assert len(ops) == 1
        assert isinstance(ops[0], AlterTablePropertiesOp)
        assert ops[0].properties == {self.PROP: expected_value}


class PrimaryIndexCacheExpireSecIntegrationTest(fixtures.TestBase):
    """End-to-end tests for the `primary_index_cache_expire_sec` property.

    StarRocks reports it only for PRIMARY KEY tables, and there only when it is above 0
    (OlapTable.getProperties).
    """

    PROP = "primary_index_cache_expire_sec"

    __backend__ = True
    __only_on__ = "starrocks"
    __requires__ = ("sqlalchemy_2",)

    @classmethod
    def setup_test_class(cls):
        """Tables are named with the worker's database, so parallel workers stay apart."""
        cls.test_schema = config.db.url.database

    _setup_autogen_context = EnableStatisticCollectOnFirstLoadIntegrationTest._setup_autogen_context

    def _create(self, connection: Connection, table_name: str, key_clause: str) -> str:
        full_name = f"{self.test_schema}.{table_name}"
        connection.exec_driver_sql(f"DROP TABLE IF EXISTS {full_name}")
        connection.exec_driver_sql(
            f"CREATE TABLE {full_name} (id INT NOT NULL, v INT) {key_clause} "
            'DISTRIBUTED BY HASH(id) PROPERTIES ("replication_num" = "1")'
        )
        return full_name

    def _ops_against(self, connection: Connection, table_name: str, key_kwargs: dict, meta_value: str) -> list:
        """Reflect the table and compare it with a model that sets the property to ``meta_value``."""
        reflected_table = Table(table_name, MetaData(), autoload_with=connection, schema=self.test_schema)
        target_table = Table(
            table_name, MetaData(),
            Column("id", Integer), Column("v", Integer),
            schema=self.test_schema,
            starrocks_distributed_by="HASH(id)",
            starrocks_properties={"replication_num": "1", self.PROP: meta_value},
            **key_kwargs,
        )
        upgrade_ops = UpgradeOps()
        compare_starrocks_table(
            self._setup_autogen_context(connection), upgrade_ops, self.test_schema, table_name,
            reflected_table, target_table,
        )
        return upgrade_ops.ops

    def test_primary_key_table_change_converges(self, connection) -> None:
        """A PRIMARY KEY table omits it at 0, which compares as 0; each change is detected and,
        once applied, leaves nothing more to change."""
        from starrocks.alembic.ops import AlterTablePropertiesOp

        table_name = "pk_index_cache_expiry"
        key_kwargs = {"starrocks_primary_key": "id"}
        full_name = self._create(connection, table_name, "PRIMARY KEY(id)")
        try:
            assert self._ops_against(connection, table_name, key_kwargs, "0") == []
            for value in ("60", "0"):
                ops = self._ops_against(connection, table_name, key_kwargs, value)
                assert len(ops) == 1
                assert isinstance(ops[0], AlterTablePropertiesOp)
                assert ops[0].properties == {self.PROP: value}
                connection.exec_driver_sql(f'ALTER TABLE {full_name} SET ("{self.PROP}" = "{value}")')
                assert self._ops_against(connection, table_name, key_kwargs, value) == []
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {full_name}")

    def test_duplicate_key_table_warns_instead_of_altering(self, connection, caplog) -> None:
        """A DUPLICATE KEY table never reports it, so a positive model value logs a warning and
        gives no ALTER, which would repeat on every run."""
        table_name = "dup_index_cache_expiry"
        full_name = self._create(connection, table_name, "DUPLICATE KEY(id)")
        try:
            caplog.set_level("WARNING", logger="starrocks.alembic.compare")
            assert self._ops_against(connection, table_name, {"starrocks_duplicate_key": "id"}, "60") == []
            assert "StarRocks only reports it for PRIMARY KEY tables" in caplog.text
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {full_name}")
