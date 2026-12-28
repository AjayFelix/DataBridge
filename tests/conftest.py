"""The tests run the real tool against a throwaway PostgreSQL database.

They create `databridge_test` on the server named by DATABRIDGE_TEST_SERVER and drop it
afterwards, so they never touch the database in your .env.
"""
import os
import shutil
import sys
from pathlib import Path

import openpyxl
import psycopg2
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import source_db  # noqa: E402

from databridge.config import get_settings  # noqa: E402
from databridge.engine import connect_target  # noqa: E402

SERVER = os.environ.get("DATABRIDGE_TEST_SERVER", "postgresql://localhost:5432")
TEST_DB = "databridge_test"


def _admin(command):
    conn = psycopg2.connect(f"{SERVER}/postgres", connect_timeout=5)
    conn.autocommit = True
    try:
        conn.cursor().execute(command)
    finally:
        conn.close()


@pytest.fixture(scope="session")
def server():
    try:
        _admin(f"DROP DATABASE IF EXISTS {TEST_DB}")
    except psycopg2.OperationalError as error:
        if os.environ.get("CI"):
            raise
        pytest.skip(f"PostgreSQL is not reachable at {SERVER}: {error}")
    _admin(f"CREATE DATABASE {TEST_DB}")
    yield f"{SERVER}/{TEST_DB}"
    _admin(f"DROP DATABASE {TEST_DB}")


class Bench:
    """The source, the sheet and the target of one test."""

    def __init__(self, dsn, sheet):
        self.dsn, self.sheet = dsn, sheet

    def source(self, *commands):
        conn = psycopg2.connect(self.dsn)
        try:
            with conn, conn.cursor() as cur:
                for command in commands:
                    command(cur) if callable(command) else cur.execute(command)
        finally:
            conn.close()

    def edit(self, sheet, changes, target_column=None, row=None):
        """Change cells of one row, found by its target column or its number."""
        book = openpyxl.load_workbook(self.sheet)
        ws = book[sheet]
        heads = [c.value for c in ws[1]]
        if target_column:
            table, name = target_column.split(".")
            row = next(r[0].row for r in ws.iter_rows(min_row=2) if (r[0].value, r[1].value) == (table, name))
        for head, value in changes.items():
            ws.cell(row, heads.index(head) + 1).value = value
        book.save(self.sheet)
        return row

    def query(self, query):
        with connect_target() as con:
            return con.execute(query).fetchall()

    def contents(self):
        """Everything a reader of the target can see, plus the keys and rejected rows."""
        return {table: self.query(f"SELECT * FROM {table} ORDER BY ALL") for table in (
            "dim_account_customer", "fact_transactions", "rejected_rows", "internal.keys")}


@pytest.fixture
def bench(server, tmp_path, monkeypatch):
    sheet = tmp_path / "banking.xlsx"
    shutil.copy(ROOT / "mapping" / "banking.xlsx", sheet)
    monkeypatch.setenv("POSTGRES_DSN", server)
    monkeypatch.setenv("POSTGRES_SCHEMA", "public")
    monkeypatch.setenv("DATABRIDGE_MAPPING", str(sheet))
    monkeypatch.setenv("DATABRIDGE_DATA_DIR", str(tmp_path / "data"))
    bench = Bench(server, sheet)
    bench.source(lambda cur: source_db.create(cur, customers=6_100, accounts=6_200, cards=500, transactions=2_000),
                 "UPDATE transactions SET type_id = NULL WHERE transaction_id IN (7, 8)")
    assert get_settings().mapping_path == sheet
    return bench
