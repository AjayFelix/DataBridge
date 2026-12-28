"""Reads PostgreSQL: its structure, and its rows as CSV files that DuckDB can load."""
from contextlib import contextmanager
from dataclasses import dataclass

import psycopg2
from psycopg2 import sql

TYPES = {
    "smallint": "SMALLINT", "integer": "INTEGER", "bigint": "BIGINT",
    "real": "FLOAT", "double precision": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
    "timestamp without time zone": "TIMESTAMP", "timestamp with time zone": "TIMESTAMPTZ",
}


@dataclass(frozen=True)
class SourceTable:
    name: str
    columns: dict[str, str]  # column name: DuckDB type
    primary_key: list[str]


class Snapshot:
    """One read-only transaction, so every table is seen as of the same moment."""

    def __init__(self, conn, schema: str):
        self._conn = conn
        self._schema = schema

    def _query(self, query, params=()):
        with self._conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall()

    def _name(self, table: str):
        return sql.Identifier(self._schema, table)

    def tables(self) -> dict[str, SourceTable]:
        keys: dict[str, list[str]] = {}
        for table, column in self._query(
                """SELECT tc.table_name, kc.column_name
                   FROM information_schema.table_constraints tc
                   JOIN information_schema.key_column_usage kc
                        USING (constraint_schema, constraint_name, table_schema, table_name)
                   WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = %s
                   ORDER BY kc.ordinal_position""", (self._schema,)):
            keys.setdefault(table, []).append(column)
        columns: dict[str, dict[str, str]] = {}
        for table, column, data_type, precision, scale in self._query(
                """SELECT table_name, column_name, data_type, numeric_precision, numeric_scale
                   FROM information_schema.columns WHERE table_schema = %s
                   ORDER BY table_name, ordinal_position""", (self._schema,)):
            if data_type == "numeric":
                # DECIMAL, never a floating-point type: money must stay exact.
                duck_type = f"DECIMAL({precision},{scale})" if precision and precision <= 38 else "DECIMAL(38,10)"
            else:
                duck_type = TYPES.get(data_type, "VARCHAR")
            columns.setdefault(table, {})[column] = duck_type
        return {t: SourceTable(t, c, keys.get(t, [])) for t, c in columns.items()}

    def count(self, table: str) -> int:
        return self._query(sql.SQL("SELECT count(*) FROM {}").format(self._name(table)))[0][0]

    def total(self, table: str, column: str):
        query = sql.SQL("SELECT coalesce(sum({}), 0) FROM {}").format(sql.Identifier(column), self._name(table))
        return self._query(query)[0][0]

    def export(self, table: SourceTable, path, changed_at: str | None = None, since: str | None = None) -> None:
        """Write the table to a CSV file: all of it, or the rows changed at or after `since`."""
        query = sql.SQL("SELECT {} FROM {}").format(
            sql.SQL(", ").join(map(sql.Identifier, table.columns)), self._name(table.name))
        if since is not None:
            # At or after, not only after: another row can carry the same time as the last one read.
            # Reading a row again is harmless, because it replaces itself.
            query += sql.SQL(" WHERE {0} >= {1} OR {0} IS NULL").format(
                sql.Identifier(changed_at), sql.Literal(since))
        with self._conn.cursor() as cur, open(path, "wb") as f:
            cur.copy_expert(sql.SQL("COPY ({}) TO STDOUT WITH (FORMAT csv, ENCODING 'UTF8')").format(query), f)


@contextmanager
def open_snapshot(dsn: str, schema: str):
    conn = psycopg2.connect(dsn)
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        yield Snapshot(conn, schema)
    finally:
        conn.close()
