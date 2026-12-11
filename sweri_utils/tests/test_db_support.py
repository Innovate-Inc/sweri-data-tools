import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, TestResult
from unittest.mock import patch, MagicMock
from uuid import uuid4

from psycopg import sql as pg_sql
from psycopg.errors import SyntaxError as PostgresSyntaxError

from sweri_utils.tests import db_support


class DatabaseSupportTests(TestCase):
    def test_db_test_case_sets_up_database_and_cleans_up_after_failures(self):
        for failure in (None, "setup", "test"):
            with self.subTest(failure=failure):
                database = MagicMock()
                context = MagicMock()
                context.__enter__.return_value = database
                settings = {"dbname": "admin"}
                schema_file = Path("custom_schema.sql")

                class ExampleDbTests(db_support.DbTestCase):
                    def setUp(self):
                        super().setUp()
                        if failure == "setup":
                            raise RuntimeError("setup failed")

                    def test_database(self):
                        self.assertEqual(self.settings, settings)
                        self.assertIs(self.test_database, database)
                        self.assertIs(self.conn, database.connection)
                        if failure == "test":
                            self.fail("test failed")

                ExampleDbTests.schema_file = schema_file
                with (
                    patch.object(db_support, "connection_settings", return_value=settings),
                    patch.object(db_support, "temporary_database", return_value=context) as create,
                ):
                    result = TestResult()
                    ExampleDbTests("test_database").run(result)

                create.assert_called_once_with(settings, schema_file)
                context.__enter__.assert_called_once()
                context.__exit__.assert_called_once()
                self.assertEqual(len(result.errors), int(failure == "setup"))
                self.assertEqual(len(result.failures), int(failure == "test"))

    def test_connection_settings_require_explicit_configuration(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
            ValueError, "DB_HOST, DB_NAME, DB_USER, DB_PASSWORD"
        ):
            db_support.connection_settings()

    def test_connection_settings_use_existing_environment(self):
        environment = {
            "DB_HOST": "localhost", "DB_NAME": "admin", "DB_USER": "tester",
            "DB_PASSWORD": "test", "DB_PORT": "5433",
        }
        with patch.dict(os.environ, environment, clear=True):
            self.assertEqual(db_support.connection_settings(), {
                "host": "localhost", "port": "5433", "dbname": "admin",
                "user": "tester", "password": "test",
            })

    def test_temporary_database_is_dropped_after_use_or_setup_failure(self):
        for fail_setup in (False, True):
            with self.subTest(fail_setup=fail_setup):
                admin, connection = MagicMock(), MagicMock()
                admin.__enter__.return_value = admin
                connection.__enter__.return_value = connection
                if fail_setup:
                    connection.execute.side_effect = RuntimeError("schema failed")

                settings = {"dbname": "admin"}
                with patch.object(db_support.psycopg, "connect", side_effect=[admin, connection]) as connect:
                    if fail_setup:
                        with self.assertRaisesRegex(RuntimeError, "schema failed"):
                            with db_support.temporary_database(settings):
                                self.fail("setup should fail")
                    else:
                        with db_support.temporary_database(settings) as database:
                            self.assertIs(database.connection, connection)
                            self.assertTrue(database.settings["dbname"].startswith("sweri_test_"))

                created = admin.execute.call_args_list[0].args[0]
                dropped = admin.execute.call_args_list[1].args[0]
                self.assertIsInstance(created, pg_sql.Composed)
                self.assertEqual(
                    created.as_string().replace("CREATE DATABASE", "DROP DATABASE").replace(
                        " TEMPLATE template0", ""
                    ),
                    dropped.as_string(),
                )
                self.assertEqual(connect.call_args_list[0].kwargs, {**settings, "autocommit": True})
                self.assertTrue(connect.call_args_list[1].kwargs["dbname"].startswith("sweri_test_"))

    def test_temporary_database_overrides_and_restores_environment(self):
        for original_name in (None, "admin", ""):
            for failure in (None, "setup", "body"):
                with self.subTest(original_name=original_name, failure=failure):
                    environment = {} if original_name is None else {"DB_NAME": original_name}
                    admin, connection = MagicMock(), MagicMock()
                    admin.__enter__.return_value = admin
                    connection.__enter__.return_value = connection
                    if failure == "setup":
                        connection.execute.side_effect = RuntimeError("setup failed")

                    with (
                        patch.dict(os.environ, environment, clear=True),
                        patch.object(db_support.psycopg, "connect", side_effect=[admin, connection]),
                    ):
                        def use_database():
                            with db_support.temporary_database({"dbname": "admin"}) as database:
                                self.assertEqual(os.environ["DB_NAME"], database.settings["dbname"])
                                if failure == "body":
                                    raise RuntimeError("body failed")

                        if failure:
                            with self.assertRaisesRegex(RuntimeError, f"{failure} failed"):
                                use_database()
                        else:
                            use_database()

                        self.assertEqual(os.environ.get("DB_NAME"), original_name)
                        self.assertEqual("DB_NAME" in os.environ, original_name is not None)

    def test_nested_temporary_databases_restore_outer_environment(self):
        connections = [MagicMock() for _ in range(4)]
        for connection in connections:
            connection.__enter__.return_value = connection
        with (
            patch.dict(os.environ, {"DB_NAME": "admin"}, clear=True),
            patch.object(db_support.psycopg, "connect", side_effect=connections),
        ):
            with db_support.temporary_database({"dbname": "admin"}) as outer:
                self.assertEqual(os.environ["DB_NAME"], outer.settings["dbname"])
                with db_support.temporary_database(outer.settings) as inner:
                    self.assertEqual(os.environ["DB_NAME"], inner.settings["dbname"])
                    self.assertNotEqual(inner.settings["dbname"], outer.settings["dbname"])
                self.assertEqual(os.environ["DB_NAME"], outer.settings["dbname"])
            self.assertEqual(os.environ["DB_NAME"], "admin")


class DatabaseLifecycleTests(db_support.DbTestCase):
    def test_environment_connection_uses_temporary_database(self):
        with db_support.psycopg.connect(**db_support.connection_settings()) as connection:
            self.assertEqual(
                connection.execute("SELECT current_database()").fetchone(),
                (self.test_database.settings["dbname"],),
            )

    def test_temporary_database_is_removed_after_setup_failure(self):
        database_id = uuid4()
        name = f"sweri_test_{database_id.hex}"
        with TemporaryDirectory() as temp_dir, patch.object(db_support, "uuid4", return_value=database_id):
            schema_file = Path(temp_dir) / "invalid.sql"
            schema_file.write_text("THIS IS NOT SQL", encoding="utf-8")
            with self.assertRaisesRegex(PostgresSyntaxError, "syntax error"):
                with db_support.temporary_database(self.settings, schema_file):
                    self.fail("invalid schema should fail")
        self.assertEqual(self.test_database.connection.execute(
            "SELECT count(*) FROM pg_database WHERE datname = %s", (name,)
        ).fetchone(), (0,))

    def test_temporary_database_is_removed_after_test_failure(self):
        database_id = uuid4()
        name = f"sweri_test_{database_id.hex}"
        with patch.object(db_support, "uuid4", return_value=database_id):
            with self.assertRaisesRegex(RuntimeError, "test failed"):
                with db_support.temporary_database(self.settings) as database:
                    self.assertEqual(database.connection.execute("SELECT current_database()").fetchone(), (name,))
                    raise RuntimeError("test failed")
        self.assertEqual(self.test_database.connection.execute(
            "SELECT count(*) FROM pg_database WHERE datname = %s", (name,)
        ).fetchone(), (0,))
