import os
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from unittest import TestCase
from uuid import uuid4

import psycopg
from psycopg import sql


SCHEMA_FILE = Path(__file__).parent / "sql" / "query_schema.sql"


class DbTestCase(TestCase):
    schema_file = SCHEMA_FILE

    def setUp(self):
        super().setUp()
        self.settings = connection_settings()
        self.test_database = self.enterContext(
            temporary_database(self.settings, self.schema_file)
        )
        self.conn = self.test_database.connection


def connection_settings():
    required = ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise ValueError(f"Missing database settings: {', '.join(missing)}")
    return {
        "host": os.environ["DB_HOST"],
        "port": os.environ.get("DB_PORT") or "5432",
        "dbname": os.environ["DB_NAME"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
    }


@dataclass
class TestDatabase:
    settings: dict = field(repr=False)
    connection: psycopg.Connection

    def connect(self):
        return psycopg.connect(**self.settings, autocommit=True)


@contextmanager
def temporary_database(settings, schema_file=SCHEMA_FILE):
    database_name = f"sweri_test_{uuid4().hex}"
    test_settings = {**settings, "dbname": database_name}
    with psycopg.connect(**settings, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(
            sql.Identifier(database_name)
        ))
        try:
            with psycopg.connect(**test_settings, autocommit=True) as connection:
                connection.execute("CREATE EXTENSION postgis")
                connection.execute(schema_file.read_text(encoding="utf-8"))
                previous_database = os.environ.get("DB_NAME")
                os.environ["DB_NAME"] = database_name
                try:
                    yield TestDatabase(test_settings, connection)
                finally:
                    if previous_database is None:
                        os.environ.pop("DB_NAME", None)
                    else:
                        os.environ["DB_NAME"] = previous_database
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(database_name)))
