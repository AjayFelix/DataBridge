"""The dashboard, run without a browser."""
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from databridge.mapping import Column, Target, load_mapping
from databridge.views import _feeds, bridge_svg, mapping_html

APP = str(Path(__file__).resolve().parent.parent / "app.py")


@pytest.fixture
def app(bench):
    return AppTest.from_file(APP, default_timeout=60)


def test_the_mapping_page_shows_every_column(app):
    app.run()
    assert not app.exception and not app.error
    assert [h.value for h in app.header] == ["dim_account_customer", "fact_transactions"]


def test_the_mapping_page_reports_problems_in_the_sheet(app, bench):
    bench.edit("Columns", {"Source column": "acount_type"}, "dim_account_customer.account_type")
    app.run()
    assert "Did you mean account_type?" in app.error[0].value


def test_an_unreachable_source_is_explained(app, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql://localhost:1/none")
    app.run()
    assert "PostgreSQL did not accept the connection" in app.error[0].value


def test_sheet_text_is_escaped():
    column = Column(2, "t", "<script>", "DATE", "SQL", "<script>", "<script>", "<script>", False)
    target = Target(2, "t", "s", ["id"], [column])
    assert "<script>" not in mapping_html(target)
    fixed = Column(2, "t", "<script>", "DATE", "Fixed", "", "", "<script>", False)
    assert "<script>" not in bridge_svg(Target(2, "<script>", "s", ["id"], [fixed]))


def test_the_bridge_follows_the_sql_and_not_the_notes_in_the_sheet(bench):
    bench.edit("Columns", {"Source table": "cards"}, "dim_account_customer.branch_name")
    accounts, _ = load_mapping(bench.sheet).targets
    feeds = {c.name: _feeds(c, accounts) for c in accounts.columns}
    assert feeds["branch_name"] == ["branches"]
    assert feeds["account_status"] == ["accounts"]
    assert feeds["currency"] == []
