"""DataBridge dashboard: read the mapping, run it, look at what changed and what was rejected."""
from pathlib import Path

import duckdb
import psycopg2
import streamlit as st
import streamlit.components.v2

from databridge.config import get_settings
from databridge.engine import BalanceError, connect_target, load_checked_mapping, run
from databridge.mapping import MappingError
from databridge.source import open_snapshot
from databridge.views import bridge_svg, mapping_html, tally_html

STATIC = Path(__file__).parent / "static"
ERRORS = (MappingError, BalanceError, FileNotFoundError, psycopg2.Error, duckdb.Error, ValueError)

# The rule colors match the ones in the workbook.
COLORS = {
    "light": {"ink": "#0c1320", "muted": "#4a5566", "faint": "#a4aebb", "line": "#dde3ea", "alert": "#b3261e",
              "key": "#e3dcf3", "direct": "#d8eee6", "fixed": "#fbe8c8", "sql": "#d6e6f8", "on-tint": "#0c1320",
              "wire-key": "#7a5fc0", "wire-direct": "#0a8a79", "wire-fixed": "#c9730a", "wire-sql": "#2f6fb5"},
    "dark": {"ink": "#f3f6fa", "muted": "#a3aebd", "faint": "#566274", "line": "#232d3b", "alert": "#ff8a80",
             "key": "#4a3f6b", "direct": "#1d5446", "fixed": "#674a16", "sql": "#234d78", "on-tint": "#f3f6fa",
             "wire-key": "#9a83dc", "wire-direct": "#2ba893", "wire-fixed": "#d08a2e", "wire-sql": "#4f8fd6"},
}


def show(error: Exception) -> None:
    if isinstance(error, MappingError):
        st.error(f"The mapping sheet has {len(error.problems)} problem(s). No data was changed.\n\n"
                 + "\n".join(f"- {p}" for p in error.problems))
    elif isinstance(error, psycopg2.OperationalError):
        st.error("PostgreSQL did not accept the connection. Check that it is running and that POSTGRES_DSN in "
                 f".env is right.\n\n`{str(error).strip().splitlines()[0]}`")
    elif isinstance(error, BalanceError):
        st.error(f"Source and target do not balance, so nothing was saved.\n\n{error}")
    else:
        st.error(str(error))


# st.html() removes drawings, so the bridge is a small component of its own.
BRIDGE = st.components.v2.component(
    "databridge_bridge", html='<div class="box"></div>', css=(STATIC / "bridge.css").read_text(),
    js="export default ({data, parentElement}) => {"
       " const box = parentElement.querySelector('.box'); if (box.dataset.svg !== data) {"
       " box.innerHTML = data; box.dataset.svg = data; } }")


def lead(text: str) -> None:
    st.html(f'<p class="lead">{text}</p>')


def mapping_page():
    settings = get_settings()
    st.title("The sheet is the pipeline", anchor=False)
    lead(f"DataBridge builds each table as {settings.mapping_path.name} describes. Change the sheet, and the next "
         "run changes the result.")
    try:
        with open_snapshot(settings.postgres_dsn, settings.postgres_schema) as snapshot:
            mapping, _ = load_checked_mapping(settings, snapshot)
    except ERRORS as error:
        show(error)
        return
    for target in mapping.targets:
        st.header(target.table, anchor=False)
        lead(f"One row for each row of {target.main}. Point at a column to follow its cable.")
        BRIDGE(data=bridge_svg(target), key=f"bridge_{target.table}")
        with st.expander(f"Read the {len(target.columns)} rules"):
            st.html(mapping_html(target))


def last_run():
    """When the latest run finished, and what it did to each table."""
    with connect_target() as con:
        return con.execute("""
            SELECT finished_at, name, inserted, updated, removed, unchanged, rejected FROM internal.runs
            WHERE kind = 'target' AND finished_at = (SELECT max(finished_at) FROM internal.runs)""").fetchall()


def run_page():
    heading = st.empty()
    with st.container(horizontal=True):
        changed = st.button("Load what changed", type="primary")
        everything = st.button("Read everything again")
    if changed or everything:
        lines = []
        with st.status("Running", expanded=True) as status:
            log = st.empty()

            def progress(message):
                lines.append(message)
                log.code("\n".join(lines), language=None)

            try:
                run(full=everything, progress=progress)
                problem = None
                status.update(label="Finished", state="complete", expanded=False)
            except ERRORS as error:
                problem = error
                status.update(label="Stopped. Nothing was saved", state="error", expanded=False)
        if problem:
            show(problem)

    rows = last_run()
    with heading.container():
        if not rows:
            st.title("Nothing has been loaded yet", anchor=False)
            lead("Load the source to build the tables in the mapping sheet.")
            return
        when, total = rows[0][0], sum(sum(r[2:5]) for r in rows)
        st.title(f"{total:,} rows changed" if total else "Nothing had changed", anchor=False)
        lead(f"Last run on {when.day} {when:%B %Y at %H:%M}.")
    st.html(tally_html([r[1:] for r in rows]))

    if sum(r[6] for r in rows):
        st.header("Rejected rows", anchor=False)
        lead("These rows are held back until the source or the sheet is corrected.")
        with connect_target() as con:
            st.dataframe(con.execute("""
                SELECT target_table AS "Table", column_name AS "Column", problem AS "Problem", count(*) AS "Rows",
                       string_agg(row_key, ', ' ORDER BY try_cast(row_key AS BIGINT), row_key) AS "Row keys"
                FROM rejected_rows GROUP BY ALL ORDER BY ALL""").df(), hide_index=True)


def explore_page():
    st.title("Explore the result", anchor=False)
    with connect_target() as con:
        tables = [r[0] for r in con.execute(
            "SELECT view_name FROM duckdb_views() WHERE schema_name = 'main' AND NOT internal ORDER BY 1").fetchall()]
        if tables == ["rejected_rows"]:
            st.info("There is nothing to explore yet. Load the source on the Run page first.")
            return
        table = st.segmented_control("Table", tables, default=tables[0]) or tables[0]
        st.dataframe(con.execute(f'SELECT * FROM "{table}" LIMIT 100').df(), hide_index=True, height=390)
        st.header("Ask a question in SQL", anchor=False)
        query = st.text_area("Query, read only", height=130, value=f'SELECT count(*) AS rows FROM "{table}"')
        if st.button("Run query", type="primary"):
            try:
                statements = con.extract_statements(query)
                if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
                    raise ValueError("Only a single SELECT statement can be run here.")
                st.dataframe(con.execute(query).df(), hide_index=True)
            except ERRORS as error:
                show(error)


st.set_page_config(page_title="DataBridge", page_icon=str(STATIC / "icon.svg"), layout="wide")
theme = "dark" if st.context.theme.type == "dark" else "light"
st.logo(str(STATIC / f"wordmark-{theme}.svg"), size="large")
variables = "".join(f"--{name}:{value};" for name, value in COLORS[theme].items())
st.html(f"<style>.stApp{{{variables}}}\n{(STATIC / 'mapping.css').read_text()}</style>")
st.navigation([
    st.Page(mapping_page, title="Mapping", default=True),
    st.Page(run_page, title="Run", url_path="run"),
    st.Page(explore_page, title="Explore", url_path="explore"),
], position="top").run()
