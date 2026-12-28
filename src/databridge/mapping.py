"""Reads the mapping workbook and checks that it is complete and consistent.

Everything here works from the workbook alone. check.py then compares it with the
real source database.
"""
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import openpyxl

RULES = ("Key", "Direct", "Fixed", "SQL")

SOURCE_HEADERS = ["Source table", "Changed-at column"]
TARGET_HEADERS = ["Target table", "One row per", "Row key"]
COLUMN_HEADERS = ["Target table", "Target column", "Data type", "Rule", "Source table", "Source column",
                  "Transformation logic", "Required"]

NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
DATA_TYPE = re.compile(
    r"(SMALLINT|INTEGER|BIGINT|DOUBLE|BOOLEAN|DATE|TIMESTAMP|VARCHAR(\(\d+\))?|DECIMAL\(\d+, ?\d+\))")


@dataclass(frozen=True)
class Problem:
    """Something wrong in the workbook, and where to find it."""
    sheet: str
    row: int
    message: str

    def __str__(self) -> str:
        return f"{self.sheet}, row {self.row}: {self.message}"


class MappingError(Exception):
    def __init__(self, problems: list[Problem]):
        self.problems = problems
        super().__init__("\n".join(map(str, problems)))


@dataclass(frozen=True)
class Source:
    row: int
    table: str
    changed_at: str | None


@dataclass(frozen=True)
class Column:
    row: int
    target: str
    name: str
    data_type: str
    rule: str
    source_table: str
    source_column: str
    logic: str
    required: bool


@dataclass(frozen=True)
class Target:
    row: int
    table: str
    main: str
    row_key: list[str]
    columns: list[Column] = field(default_factory=list)


@dataclass(frozen=True)
class Mapping:
    sources: list[Source]
    targets: list[Target]


def _text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ") if value.time() != datetime.min.time() else value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _rows(workbook, sheet: str, headers: list[str], problems: list[Problem]):
    """Yield (row number, {header: text}) for each filled row, finding columns by their header."""
    if sheet not in workbook.sheetnames:
        problems.append(Problem(sheet, 1, "this sheet is missing"))
        return
    rows = workbook[sheet].iter_rows(values_only=True)
    found = [_text(value) for value in next(rows, ())]
    missing = [h for h in headers if h not in found]
    if missing:
        problems.append(Problem(sheet, 1, f"missing column heading: {', '.join(missing)}"))
        return
    positions = {h: found.index(h) for h in headers}
    for number, values in enumerate(rows, start=2):
        cells = {h: _text(values[i]) if i < len(values) else "" for h, i in positions.items()}
        if any(cells.values()):
            yield number, cells


def load_mapping(path: Path) -> Mapping:
    if not Path(path).exists():
        raise FileNotFoundError(f"mapping sheet not found: {path}")
    workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
    problems: list[Problem] = []
    try:
        sources = _read_sources(workbook, problems)
        targets = _read_targets(workbook, problems, {s.table for s in sources})
        _read_columns(workbook, problems, targets)
    finally:
        workbook.close()
    for target in targets.values():
        if not target.columns:
            problems.append(Problem("Targets", target.row, f"{target.table} has no rows in the Columns sheet"))
    if not problems and not targets:
        problems.append(Problem("Targets", 2, "no target table is defined"))
    if problems:
        raise MappingError(problems)
    return Mapping(sources, list(targets.values()))


def _read_sources(workbook, problems) -> list[Source]:
    sources: dict[str, Source] = {}
    for row, cells in _rows(workbook, "Sources", SOURCE_HEADERS, problems):
        table = cells["Source table"]
        if not NAME.fullmatch(table):
            problems.append(Problem("Sources", row, f"{table!r} is not a valid table name"))
        elif table in sources:
            problems.append(Problem("Sources", row, f"{table} is listed twice"))
        else:
            sources[table] = Source(row, table, cells["Changed-at column"] or None)
    return list(sources.values())


def _read_targets(workbook, problems, source_tables: set[str]) -> dict[str, Target]:
    targets: dict[str, Target] = {}
    for row, cells in _rows(workbook, "Targets", TARGET_HEADERS, problems):
        table, main = cells["Target table"], cells["One row per"]
        row_key = [part.strip() for part in cells["Row key"].split(",") if part.strip()]
        if not NAME.fullmatch(table):
            problems.append(Problem("Targets", row, f"{table!r} is not a valid table name"))
            continue
        if table in targets:
            problems.append(Problem("Targets", row, f"{table} is listed twice"))
            continue
        if table in source_tables or table == "rejected_rows":
            problems.append(Problem("Targets", row, f"{table} is already the name of another table"))
        if main not in source_tables:
            problems.append(Problem("Targets", row, f"'One row per' must name a table from the Sources sheet, "
                                                    f"not {main or 'blank'}"))
        if not row_key:
            problems.append(Problem("Targets", row, "'Row key' is blank"))
        targets[table] = Target(row, table, main, row_key)
    return targets


def _read_columns(workbook, problems, targets: dict[str, Target]) -> None:
    rules = {rule.lower(): rule for rule in RULES}
    for row, cells in _rows(workbook, "Columns", COLUMN_HEADERS, problems):
        def problem(message, row=row):
            problems.append(Problem("Columns", row, message))

        target = targets.get(cells["Target table"])
        if target is None:
            problem(f"{cells['Target table'] or 'a blank target table'} is not in the Targets sheet")
            continue
        name = cells["Target column"]
        if not NAME.fullmatch(name):
            problem(f"{name!r} is not a valid column name")
        elif name in {c.name for c in target.columns}:
            problem(f"{target.table}.{name} is mapped twice")

        data_type = cells["Data type"].upper()
        if not DATA_TYPE.fullmatch(data_type):
            problem(f"{name}: data type {data_type or 'blank'} is not supported")

        rule = rules.get(cells["Rule"].lower())
        logic = cells["Transformation logic"]
        if rule is None:
            problem(f"{name}: rule must be one of {', '.join(RULES)}, not {cells['Rule'] or 'blank'}")
        elif rule == "Direct" and cells["Source table"] != target.main:
            problem(f"{name}: a Direct rule reads from {target.main}, the 'One row per' table. "
                    f"Use an SQL rule to read from {cells['Source table'] or 'another table'}")
        elif rule == "Direct" and not cells["Source column"]:
            problem(f"{name}: a Direct rule needs a source column")
        elif rule in ("Fixed", "SQL") and not logic:
            problem(f"{name}: a {rule} rule needs a value in 'Transformation logic'")
        elif rule == "Key" and any(c.rule == "Key" for c in target.columns):
            problem(f"{name}: {target.table} already has a Key column")
        elif rule == "Key" and data_type not in ("INTEGER", "BIGINT"):
            problem(f"{name}: a Key column must be INTEGER or BIGINT")

        required = cells["Required"].lower()
        if required not in ("yes", "no", ""):
            problem(f"{name}: 'Required' must be Yes or No")
        target.columns.append(Column(row, target.table, name, data_type, rule or "", cells["Source table"],
                                     cells["Source column"], logic, required == "yes"))
