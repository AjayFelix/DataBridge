"""Checks the mapping against the real source tables, before any data is read.

Each SQL cell is parsed and then planned against empty copies of the source tables.
That finds a misspelt column or a wrong type in seconds, not halfway through a load.
"""
import json
import re
from difflib import get_close_matches

import duckdb

from databridge.mapping import Column, Mapping, Problem, Target
from databridge.source import SourceTable

# These depend on the order rows happen to be read in, although DuckDB marks them as stable.
ORDER_DEPENDENT = {"first", "last", "any_value", "arbitrary"}


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def cell_sql(logic: str) -> str:
    """The SQL of a mapping cell, as one bracketed value. The line break ends a trailing comment."""
    return f"({logic.strip().rstrip(';')}\n)"


def _is_query(logic: str) -> bool:
    return re.match(r"\s*(select|with)\b", logic, re.IGNORECASE) is not None


def _nodes(tree):
    if isinstance(tree, dict):
        yield tree
        tree = list(tree.values())
    if isinstance(tree, list):
        for value in tree:
            yield from _nodes(value)


def _first_line(error: Exception) -> str:
    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    message = lines[0].split("Error: ", 1)[-1]
    hint = next((line for line in lines[1:] if line.startswith(("Did you mean", "Candidate"))), "")
    return f"{message} {hint}".strip()


def _closest(name: str, options) -> str:
    match = get_close_matches(name, options, n=1)
    return f". Did you mean {match[0]}?" if match else ""


def _parse(con, logic: str) -> dict:
    """DuckDB's parsed form of a mapping cell."""
    body = logic.strip().rstrip(";")
    query = body if _is_query(body) else f"SELECT {body}"
    parsed = json.loads(con.execute("SELECT json_serialize_sql(?)", [query]).fetchone()[0])
    if parsed["error"]:
        raise duckdb.ParserException(parsed["error_message"])
    if len(parsed["statements"]) != 1:
        raise duckdb.ParserException("only one statement is allowed")
    return parsed["statements"][0]["node"]


def _unstable(con, tree: dict) -> str | None:
    """What in this SQL could give a different answer next time, or None if nothing could."""
    names = set()
    for node in _nodes(tree):
        name = (node.get("function_name") or "").lower()
        if name:
            names.add(name)
        if name == "age" and len(node["arguments"]) == 1:
            return "age() with one date"
        if node.get("type") == "COLUMN_REF" and len(node["column_names"]) == 1:
            # current_date and its relatives are written without brackets, like a column.
            names.add(node["column_names"][0].lower())
        kinds = {m.get("type") for m in node.get("modifiers") or [] if isinstance(m, dict)}
        if "LIMIT_MODIFIER" in kinds and "ORDER_MODIFIER" not in kinds:
            return "LIMIT without ORDER BY"
    # A function has one entry for each kind of argument. The time zone versions of "-" and strftime()
    # count as unstable because they depend on the session's time zone, which UTC makes constant. So
    # only a function that is unstable for every kind of argument is refused.
    unstable = {row[0] for row in con.execute(
        "SELECT function_name FROM duckdb_functions() GROUP BY function_name "
        "HAVING bool_and(stability <> 'CONSISTENT')").fetchall()}
    found = sorted(names & (unstable | ORDER_DEPENDENT))
    return f"{found[0]}()" if found else None


def _unknown_column(tree: dict, tables: dict[str, list[str]]) -> str | None:
    """Name a misspelt `table.column`. DuckDB reports one inside a subquery as a missing table."""
    aliases: dict[str, set[str]] = {}
    for node in _nodes(tree):
        if node.get("type") == "BASE_TABLE":
            aliases.setdefault((node["alias"] or node["table_name"]).lower(), set()).add(node["table_name"].lower())
    for node in _nodes(tree):
        if node.get("type") != "COLUMN_REF" or len(node["column_names"]) != 2:
            continue
        alias, column = (name.lower() for name in node["column_names"])
        used = aliases.get(alias, {alias})
        if used <= tables.keys() and not any(column in tables[table] for table in used):
            table = min(used)
            return f"{table} has no column {column}" + _closest(column, tables[table])
    return None


def tables_read(logic: str) -> list[str]:
    """The tables an SQL rule reads, in the order they appear, taken from the SQL itself."""
    with duckdb.connect() as con:
        tree = _parse(con, logic)
    found, aliases = [], set()
    for node in _nodes(tree):
        if node.get("type") == "BASE_TABLE":
            found.append(node["table_name"])
            aliases.add((node["alias"] or node["table_name"]).lower())
    # What is left is a reference to the current row, such as accounts.customer_id.
    for node in _nodes(tree):
        if node.get("type") == "COLUMN_REF" and len(node["column_names"]) == 2:
            table = node["column_names"][0]
            if table.lower() not in aliases:
                found.append(table)
    return list(dict.fromkeys(found))


def _check_sql(con, target: Target, column: Column, tables: dict[str, list[str]]) -> str | None:
    try:
        tree = _parse(con, column.logic)
        if len(tree.get("select_list", [None])) != 1:
            return "the SQL must give one value"
        reason = _unstable(con, tree)
        if reason:
            return f"{reason} can give a different answer on each run, so a repeat run would change the data"
        unknown = _unknown_column(tree, tables)
        if unknown:
            return unknown
        con.execute(f"DESCRIBE SELECT {cell_sql(column.logic)} FROM source.{quote(target.main)} AS {quote(target.main)}")
    except duckdb.Error as error:
        return _first_line(error)
    return None


def check_mapping(mapping: Mapping, tables: dict[str, SourceTable]) -> list[Problem]:
    problems = []
    for source in mapping.sources:
        table = tables.get(source.table)
        if table is None:
            problems.append(Problem("Sources", source.row, f"the source database has no table {source.table}"
                                                           + _closest(source.table, tables)))
        elif source.changed_at and source.changed_at not in table.columns:
            problems.append(Problem("Sources", source.row, f"{source.table} has no column {source.changed_at}"
                                                           + _closest(source.changed_at, table.columns)))
        elif source.changed_at and not table.primary_key:
            problems.append(Problem("Sources", source.row, f"{source.table} has no primary key, so changed rows "
                                                           "cannot be matched. Leave 'Changed-at column' blank"))
    if problems:
        return problems

    with duckdb.connect(config={"enable_external_access": False}) as con:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("CREATE SCHEMA source")
        for source in mapping.sources:
            columns = ", ".join(f"{quote(c)} {t}" for c, t in tables[source.table].columns.items())
            con.execute(f"CREATE TABLE source.{quote(source.table)} ({columns})")
        con.execute("SET search_path = 'main,source'")

        # The tables an SQL rule can use, in lower case because SQL ignores the case of names.
        usable = {s.table.lower(): [c.lower() for c in tables[s.table].columns] for s in mapping.sources}

        for target in mapping.targets:
            available = tables[target.main].columns
            for name in target.row_key:
                if name not in available:
                    problems.append(Problem("Targets", target.row, f"{target.main} has no column {name}"
                                                                   + _closest(name, available)))
            for column in target.columns:
                message = None
                if column.rule == "Direct" and column.source_column not in available:
                    message = (f"{target.main} has no column {column.source_column}"
                               + _closest(column.source_column, available))
                elif column.rule == "Fixed":
                    value = con.execute(f"SELECT TRY_CAST({literal(column.logic)} AS {column.data_type})")
                    if value.fetchone()[0] is None:
                        message = f"{column.logic!r} is not a valid {column.data_type}"
                elif column.rule == "SQL":
                    message = _check_sql(con, target, column, usable)
                if message:
                    problems.append(Problem("Columns", column.row, f"{column.name}: {message}"))
            # Later targets may look up values in this one.
            columns = ", ".join(f"{quote(c.name)} {c.data_type}" for c in target.columns)
            con.execute(f"CREATE TABLE {quote(target.table)} ({columns})")
            usable[target.table.lower()] = [c.name.lower() for c in target.columns]
    return problems
