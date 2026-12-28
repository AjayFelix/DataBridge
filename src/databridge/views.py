"""HTML for the dashboard: the bridge, the rules and the result of a run."""
from html import escape

from databridge.check import tables_read
from databridge.mapping import Column, Target

WIDTH, LEFT, RIGHT, STEP = 1000, 250, 700, 44


def _feeds(column: Column, target: Target) -> list[str]:
    """The tables that decide this column's value."""
    if column.rule == "Fixed":
        return []
    if column.rule != "SQL":
        return [target.main]
    tables = tables_read(column.logic)
    # A lookup also names the current row, to match on. The value comes from the other table.
    return [t for t in tables if t != target.main] or [target.main]


def bridge_svg(target: Target) -> str:
    """Draw a cable from each source table to every target column it feeds."""
    feeds = [_feeds(c, target) for c in target.columns]
    tables = list(dict.fromkeys(t for tables in feeds for t in tables))
    height = STEP * max(len(target.columns), len(tables)) + 12
    # Each table sits level with the middle of the columns it feeds, but no closer than two steps apart.
    middle = {t: sum(i for i, f in enumerate(feeds) if t in f) / sum(t in f for f in feeds) for t in tables}
    tables.sort(key=middle.get)
    gap = height / len(tables) if tables else 0
    table_y = {t: gap * (i + .5) for i, t in enumerate(tables)}

    cables, columns = [], []
    for i, (column, sources) in enumerate(zip(target.columns, feeds, strict=True)):
        y, kind = STEP * (i + .5) + 6, column.rule.lower()
        paths = "".join(
            f'<path pathLength="1" d="M{LEFT} {table_y[t]:.0f}C{LEFT + 220} {table_y[t]:.0f} {RIGHT - 220} {y:.0f} '
            f'{RIGHT} {y:.0f}"/>' for t in sources)
        if not sources:
            paths = (f'<path pathLength="1" d="M{RIGHT - 70} {y:.0f}H{RIGHT}"/>'
                     f'<text class="value" x="{RIGHT - 82}" y="{y + 5:.0f}">{escape(column.logic)}</text>')
        cables.append(
            f'<g class="cable {kind}"><rect class="hit" x="{RIGHT - 10}" y="{y - STEP / 2:.0f}" '
            f'width="{WIDTH - RIGHT + 10}" height="{STEP}"/>{paths}<circle cx="{RIGHT}" cy="{y:.0f}" r="6"/>'
            f'<text class="name" x="{RIGHT + 18}" y="{y + 5:.0f}">{escape(column.name)}</text>'
            f'<text class="tag" x="{WIDTH}" y="{y + 5:.0f}">{column.rule}</text></g>')
    for table, y in table_y.items():
        columns.append(f'<g class="pier"><rect x="{LEFT - 8}" y="{y - 20:.0f}" width="8" height="40"/>'
                       f'<text x="{LEFT - 22}" y="{y + 6:.0f}">{escape(table)}</text></g>')
    summary = "; ".join(f"{c.name} from {' and '.join(f) or 'a fixed value'}"
                        for c, f in zip(target.columns, feeds, strict=True))
    return (f'<div class="bridge"><svg viewBox="0 0 {WIDTH} {height}" role="img" aria-label="{escape(target.table)}: '
            f'{escape(summary)}">{"".join(cables)}{"".join(columns)}</svg></div>')


def _origin(column: Column, target: Target) -> str:
    if column.rule == "Fixed":
        return "<small>no source</small>"
    if column.rule == "Key":
        return f"{escape(', '.join(target.row_key))}<small>{escape(target.main)}</small>"
    # For an SQL rule these cells are notes in the sheet, and may be blank.
    return f"{escape(column.source_column or 'see the SQL')}<small>{escape(column.source_table)}</small>"


def _rule(column: Column) -> str:
    kind = f'<span class="kind {column.rule.lower()}">{column.rule}</span>'
    if column.rule == "SQL":
        return f"{kind}<pre><code>{escape(column.logic)}</code></pre>"
    if column.rule == "Fixed":
        return f"{kind} {escape(column.logic)}"
    return kind


def mapping_html(target: Target) -> str:
    rows = "".join(
        f'<tr><td class="from">{_origin(c, target)}</td><td class="rule">{_rule(c)}</td>'
        f'<td><b>{escape(c.name)}</b><small>{escape(c.data_type)}{", required" if c.required else ""}</small></td></tr>'
        for c in target.columns)
    return ('<table class="map"><thead><tr><th scope="col">From</th><th scope="col">Rule</th>'
            f'<th scope="col">To</th></tr></thead><tbody>{rows}</tbody></table>')


def tally_html(rows: list[tuple]) -> str:
    """rows: (table, inserted, updated, removed, unchanged, rejected)"""
    def cell(value: int, bad: bool) -> str:
        kind = "zero" if not value else "bad" if bad else ""
        return f'<td class="{kind}">{value:,}</td>'

    body = "".join(f'<tr><th scope="row">{escape(table)}</th>'
                   + "".join(cell(v, bad=i == 4) for i, v in enumerate(counts)) + "</tr>" for table, *counts in rows)
    heads = "".join(f'<th scope="col">{h}</th>' for h in ("Inserted", "Updated", "Removed", "Unchanged", "Rejected"))
    return f'<table class="tally"><thead><tr><th scope="col">Table</th>{heads}</tr></thead><tbody>{body}</tbody></table>'
