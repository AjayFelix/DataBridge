"""Runs a mapping: extract what changed, rebuild the targets, publish the differences.

A run is one DuckDB transaction. The rows, the generated keys, the rejected rows and
the marker that says where the next run starts are saved together or not at all.

After any run the targets depend only on the source and the mapping sheet, not on how
many runs came before. That is what makes DataBridge idempotent:

1. Changed source rows replace their earlier copies in the `source` schema.
2. Every target is worked out again from those copies, inside DuckDB. A change in a
   lookup table therefore reaches every row that uses it.
3. The new result is compared with the published one, and only differences are written.
"""
import hashlib
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import duckdb

from databridge.check import cell_sql, check_mapping, literal, quote
from databridge.config import Settings, get_settings
from databridge.mapping import Column, Mapping, MappingError, Problem, Source, Target, load_mapping
from databridge.source import Snapshot, SourceTable, open_snapshot

SETUP = """
CREATE SCHEMA IF NOT EXISTS source;
CREATE SCHEMA IF NOT EXISTS internal;
CREATE TABLE IF NOT EXISTS internal.markers (source_table VARCHAR, changed_at VARCHAR, read_up_to VARCHAR);
CREATE TABLE IF NOT EXISTS internal.keys (target_table VARCHAR, row_key VARCHAR, key BIGINT);
CREATE TABLE IF NOT EXISTS internal.rejected (
    target_table VARCHAR, row_key VARCHAR, column_name VARCHAR, problem VARCHAR);
CREATE TABLE IF NOT EXISTS internal.runs (
    finished_at TIMESTAMP, mapping_file VARCHAR, mapping_hash VARCHAR, kind VARCHAR, name VARCHAR,
    read BIGINT, inserted BIGINT, updated BIGINT, removed BIGINT, unchanged BIGINT, rejected BIGINT);
CREATE OR REPLACE VIEW main.rejected_rows AS SELECT * FROM internal.rejected;
"""


class BalanceError(Exception):
    """The target does not add up to the source, so nothing was saved."""


@dataclass(frozen=True)
class Extracted:
    table: str
    read: int
    full: bool


@dataclass(frozen=True)
class Published:
    table: str
    inserted: int
    updated: int
    removed: int
    unchanged: int
    rejected: int


@dataclass(frozen=True)
class RunResult:
    extracted: list[Extracted] = field(default_factory=list)
    published: list[Published] = field(default_factory=list)

    @property
    def changed(self) -> int:
        return sum(p.inserted + p.updated + p.removed for p in self.published)

    @property
    def rejected(self) -> int:
        return sum(p.rejected for p in self.published)


def connect_target(settings: Settings | None = None):
    """Open the DuckDB file so that SQL can reach the staging folder and no other file."""
    settings = settings or get_settings()
    settings.staging_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.duckdb_path))
    # Both settings last until every connection to the file is closed, and can only be made once.
    if con.execute("SELECT current_setting('enable_external_access')").fetchone()[0]:
        con.execute(f"SET allowed_directories = [{literal(str(settings.staging_dir.resolve()))}]")
        con.execute("SET enable_external_access = false")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(SETUP)
    con.execute("SET search_path = 'main,source'")
    return con


def _one(con, query: str, params=()):
    return con.execute(query, params).fetchone()[0]


def _column_types(con, schema: str, table: str) -> dict[str, str]:
    return dict(con.execute(
        "SELECT column_name, data_type FROM duckdb_columns() WHERE schema_name = ? AND table_name = ? "
        "ORDER BY column_index", [schema, table]).fetchall())


# Extract

def _load(con, snapshot: Snapshot, table: SourceTable, staging: Path, changed_at=None, since=None) -> int:
    """Copy rows from PostgreSQL into the `source` schema, replacing earlier copies of the same rows."""
    path = staging.resolve() / f"{table.name}.csv"
    name = f"source.{quote(table.name)}"
    columns = ", ".join(f"{literal(c)}: {literal(t)}" for c, t in table.columns.items())
    try:
        snapshot.export(table, path, changed_at, since)
        con.execute(f"""CREATE OR REPLACE TEMP TABLE incoming AS SELECT * FROM read_csv(
            {literal(str(path))}, columns = {{{columns}}}, auto_detect = false, header = false,
            delim = ',', quote = '"', escape = '"', nullstr = '', allow_quoted_nulls = false)""")
    finally:
        path.unlink(missing_ok=True)
    if since is None:
        con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM incoming")
    else:
        same_row = " AND ".join(f"{name}.{quote(k)} = incoming.{quote(k)}" for k in table.primary_key)
        con.execute(f"DELETE FROM {name} USING incoming WHERE {same_row}")
        con.execute(f"INSERT INTO {name} SELECT * FROM incoming")
    return _one(con, "SELECT count(*) FROM incoming")


def _extract(con, snapshot: Snapshot, source: Source, table: SourceTable, staging: Path, full: bool) -> Extracted:
    marker = con.execute("SELECT changed_at, read_up_to FROM internal.markers WHERE source_table = ?",
                         [source.table]).fetchone()
    can_continue = (not full and source.changed_at is not None and marker is not None
                    and marker[0] == source.changed_at and marker[1] is not None
                    and _column_types(con, "source", source.table) == table.columns)
    since = marker[1] if can_continue else None
    read = _load(con, snapshot, table, staging, source.changed_at, since)

    # A deleted row leaves no trace in the changed-at column, but the counts then disagree.
    if since is not None and _one(con, f"SELECT count(*) FROM source.{quote(table.name)}") != \
            snapshot.count(table.name):
        since = None
        read += _load(con, snapshot, table, staging)

    con.execute("DELETE FROM internal.markers WHERE source_table = ?", [source.table])
    if source.changed_at:
        con.execute(f"INSERT INTO internal.markers SELECT ?, ?, CAST(max({quote(source.changed_at)}) AS VARCHAR) "
                    f"FROM source.{quote(table.name)}", [source.table, source.changed_at])
    return Extracted(source.table, read, full=since is None)


# Transform

def _expression(column: Column, target: Target) -> str:
    if column.rule == "Key":
        return "k.key"
    if column.rule == "Direct":
        return f"{quote(target.main)}.{quote(column.source_column)}"
    if column.rule == "Fixed":
        return literal(column.logic)
    return cell_sql(column.logic)


def _problem_sql(column: Column, i: int) -> str:
    """SQL that gives the reason to reject a row because of this column, or NULL."""
    raw, value = f"raw_{i}", f"value_{i}"
    cases = [f"WHEN {raw} IS NOT NULL AND {value} IS NULL THEN {literal(f'not a valid {column.data_type}')}"]
    if column.required:
        cases.append(f"WHEN {value} IS NULL THEN 'required, but blank'")
    if column.data_type.startswith("VARCHAR("):
        cases.append(f"WHEN length({value}) > {column.data_type[8:-1]} THEN {literal(f'too long for {column.data_type}')}")
    if column.data_type.startswith(("DECIMAL", "SMALLINT", "INTEGER", "BIGINT")) and column.rule != "Key":
        # A cast rounds without a word. Losing a fraction of an amount must not go unnoticed.
        cases.append(f"WHEN TRY_CAST({raw} AS DECIMAL(38, 10)) <> {value} "
                     f"THEN {literal(f'does not fit {column.data_type} exactly')}")
    return f"CASE {' '.join(cases)} END"


def _build(con, target: Target, find_fault: bool) -> None:
    """Work out every row of the target in the temporary table `built`.

    With find_fault, each SQL rule is first run alone, to name the one that fails on the data.
    """
    main = quote(target.main)
    parts = [f"CAST({main}.{quote(k)} AS VARCHAR)" for k in target.row_key]
    row_key = parts[0] if len(parts) == 1 else f"concat_ws('|', {', '.join(parts)})"
    blank = " OR ".join(f"{quote(k)} IS NULL" for k in target.row_key)
    keys = ", ".join(map(quote, target.row_key))
    rows, distinct, blanks = con.execute(
        f"SELECT count(*), (SELECT count(*) FROM (SELECT DISTINCT {keys} FROM source.{main})), "
        f"count(*) FILTER ({blank}) FROM source.{main}").fetchone()
    if blanks or rows != distinct:
        raise MappingError([Problem("Targets", target.row, f"row key {', '.join(target.row_key)} does not identify "
                                                           f"each row of {target.main}")])

    # A row keeps the key it was first given, so facts loaded earlier still point at it.
    con.execute(f"""
        INSERT INTO internal.keys
        SELECT ?, {row_key}, row_number() OVER (ORDER BY {', '.join(f'{main}.{quote(k)}' for k in target.row_key)})
               + (SELECT coalesce(max(key), 0) FROM internal.keys WHERE target_table = ?)
        FROM source.{main} AS {main}
        WHERE {row_key} NOT IN (SELECT row_key FROM internal.keys WHERE target_table = ?)
    """, [target.table] * 3)

    numbered = list(enumerate(target.columns))

    def evaluate(columns) -> str:
        raw = ", ".join(f"{_expression(c, target)} AS raw_{i}" for i, c in columns)
        return (f"SELECT {row_key} AS row_key, {raw} FROM source.{main} AS {main} "
                f"JOIN internal.keys AS k ON k.target_table = {literal(target.table)} AND k.row_key = {row_key}")

    if find_fault:
        for i, column in numbered:
            if column.rule == "SQL":
                try:
                    con.execute(f"SELECT count(raw_{i}) FROM ({evaluate([(i, column)])})").fetchone()
                except duckdb.Error as error:
                    message = str(error).splitlines()[0].split("Error: ", 1)[-1].split(" - ")[0]
                    raise MappingError([Problem("Columns", column.row, f"{column.name}: {message}")]) from error

    values = ", ".join(f"TRY_CAST(raw_{i} AS {c.data_type}) AS value_{i}" for i, c in numbered)
    con.execute(f"CREATE OR REPLACE TEMP TABLE built AS SELECT *, {values} FROM ({evaluate(numbered)})")


# Load

def _publish(con, target: Target) -> Published:
    """Bring the published table into line with `built`, writing only the rows that differ."""
    numbered = list(enumerate(target.columns))
    problems = " UNION ALL ".join(
        f"SELECT row_key, {literal(c.name)} AS column_name, {_problem_sql(c, i)} AS problem FROM built"
        for i, c in numbered)
    con.execute(f"CREATE OR REPLACE TEMP TABLE problems AS SELECT * FROM ({problems}) WHERE problem IS NOT NULL")
    con.execute("DELETE FROM internal.rejected WHERE target_table = ?", [target.table])
    con.execute("INSERT INTO internal.rejected SELECT ?, * FROM problems", [target.table])

    names = [quote(c.name) for c in target.columns]
    good = ", ".join(f"value_{i} AS {name}" for (i, _), name in zip(numbered, names, strict=True))
    con.execute(f"CREATE OR REPLACE TEMP TABLE good AS SELECT row_key, {good} FROM built "
                "WHERE row_key NOT IN (SELECT row_key FROM problems)")

    table = f"internal.{quote(target.table)}"
    if _column_types(con, "internal", target.table) != _column_types(con, "main", "good"):
        # A first run, or the sheet now describes different columns.
        con.execute(f"DROP VIEW IF EXISTS main.{quote(target.table)}")
        con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM good LIMIT 0")
        con.execute(f"CREATE VIEW main.{quote(target.table)} AS SELECT {', '.join(names)} FROM {table}")

    con.execute(f"""CREATE OR REPLACE TEMP TABLE differences AS
        SELECT coalesce(new.row_key, old.row_key) AS row_key,
               CASE WHEN old.row_key IS NULL THEN 'inserted' WHEN new.row_key IS NULL THEN 'removed'
                    ELSE 'updated' END AS change
        FROM good AS new FULL JOIN {table} AS old ON new.row_key = old.row_key
        WHERE new.row_key IS NULL OR old.row_key IS NULL
           OR ({', '.join(f'new.{n}' for n in names)},) IS DISTINCT FROM ({', '.join(f'old.{n}' for n in names)},)""")
    con.execute(f"DELETE FROM {table} WHERE row_key IN (SELECT row_key FROM differences WHERE change <> 'inserted')")
    con.execute(f"INSERT INTO {table} SELECT * FROM good "
                "WHERE row_key IN (SELECT row_key FROM differences WHERE change <> 'removed')")

    counts = dict(con.execute("SELECT change, count(*) FROM differences GROUP BY change").fetchall())
    inserted, updated = counts.get("inserted", 0), counts.get("updated", 0)
    return Published(target.table, inserted, updated, counts.get("removed", 0),
                     unchanged=_one(con, "SELECT count(*) FROM good") - inserted - updated,
                     rejected=_one(con, "SELECT count(DISTINCT row_key) FROM problems"))


def _balance(con, snapshot: Snapshot, target: Target, table: SourceTable, published: Published) -> None:
    """Every source row must be in the target or in rejected_rows, and every amount accounted for."""
    expected = snapshot.count(target.main)
    actual = _one(con, f"SELECT count(*) FROM main.{quote(target.table)}") + published.rejected
    if expected != actual:
        raise BalanceError(f"{target.table}: {target.main} has {expected:,} rows, but {actual:,} are accounted for")
    for i, column in enumerate(target.columns):
        if column.rule == "Direct" and table.columns[column.source_column].startswith("DECIMAL"):
            expected = snapshot.total(target.main, column.source_column)
            loaded = _one(con, f"SELECT coalesce(sum({quote(column.name)}), 0) FROM main.{quote(target.table)}")
            held_back = _one(con, f"SELECT coalesce(sum(raw_{i}), 0) FROM built "
                                  "WHERE row_key IN (SELECT row_key FROM problems)")
            if expected != loaded + held_back:
                raise BalanceError(f"{target.table}.{column.name}: the source total is {expected:,}, "
                                   f"but {loaded + held_back:,} is accounted for")


# The whole run

def _record(con, settings: Settings, result: RunResult) -> None:
    now = datetime.now().replace(microsecond=0)
    digest = hashlib.sha256(settings.mapping_path.read_bytes()).hexdigest()[:12]
    head = [now, settings.mapping_path.name, digest]
    for e in result.extracted:
        con.execute("INSERT INTO internal.runs VALUES (?, ?, ?, 'source', ?, ?, 0, 0, 0, 0, 0)",
                    [*head, e.table, e.read])
    for p in result.published:
        con.execute("INSERT INTO internal.runs VALUES (?, ?, ?, 'target', ?, 0, ?, ?, ?, ?, ?)",
                    [*head, p.table, p.inserted, p.updated, p.removed, p.unchanged, p.rejected])


def load_checked_mapping(settings: Settings, snapshot: Snapshot) -> tuple[Mapping, dict[str, SourceTable]]:
    mapping = load_mapping(settings.mapping_path)
    tables = snapshot.tables()
    problems = check_mapping(mapping, tables)
    if problems:
        raise MappingError(problems)
    return mapping, tables


def _attempt(con, snapshot, settings, mapping, tables, full, progress, find_fault=False) -> RunResult:
    """One try at the whole run. Either everything is saved or nothing is."""
    result = RunResult()
    con.begin()
    try:
        for source in mapping.sources:
            extracted = _extract(con, snapshot, source, tables[source.table], settings.staging_dir, full)
            result.extracted.append(extracted)
            progress(f"read {extracted.read:>9,} rows from {source.table}"
                     f"{'' if extracted.full else ' (changed rows only)'}")
        for target in mapping.targets:
            _build(con, target, find_fault)
            published = _publish(con, target)
            _balance(con, snapshot, target, tables[target.main], published)
            result.published.append(published)
            progress(f"{target.table}: {published.inserted:,} inserted, {published.updated:,} updated, "
                     f"{published.removed:,} removed, {published.unchanged:,} unchanged, "
                     f"{published.rejected:,} rejected")
        _record(con, settings, result)
        con.commit()
    except BaseException:
        con.rollback()
        raise
    return result


def run(full: bool = False, progress=print) -> RunResult:
    settings = get_settings()
    with open_snapshot(settings.postgres_dsn, settings.postgres_schema) as snapshot:
        mapping, tables = load_checked_mapping(settings, snapshot)
        progress(f"mapping {settings.mapping_path.name}: checked, no problems")
        with connect_target(settings) as con:
            try:
                return _attempt(con, snapshot, settings, mapping, tables, full, progress)
            except (duckdb.InvalidInputException, duckdb.ConversionException, duckdb.OutOfRangeException):
                # An SQL rule failed on the data itself. Nothing was saved. Go again, looking for which one.
                progress("an SQL rule failed; finding which one")
                return _attempt(con, snapshot, settings, mapping, tables, full, progress, find_fault=True)
