"""The sheet is checked before any data moves, and each problem says where it is."""
import pytest

from databridge.cli import main
from databridge.engine import run
from databridge.mapping import MappingError

PHONE = "dim_account_customer.customer_phone"


def problems(bench):
    with pytest.raises(MappingError) as caught:
        run(progress=lambda _: None)
    assert not bench.query("SELECT * FROM internal.runs")
    return [str(p) for p in caught.value.problems]


def test_the_example_sheet_has_no_problems(bench):
    assert main(["check"]) == 0


def test_a_misspelt_column_is_found_with_a_suggestion(bench):
    row = bench.edit("Columns", {"Source column": "acount_type"}, "dim_account_customer.account_type")
    assert problems(bench) == [f"Columns, row {row}: account_type: accounts has no column acount_type. "
                               "Did you mean account_type?"]


def test_every_problem_is_reported_at_once(bench):
    bench.edit("Columns", {"Data type": "MONEY"}, "fact_transactions.amount")
    bench.edit("Columns", {"Rule": "Copy"}, "fact_transactions.transaction_id")
    bench.edit("Columns", {"Transformation logic": None}, "fact_transactions.source_system")
    assert len(problems(bench)) == 3


@pytest.mark.parametrize(("logic", "expected"), [
    ("SELECT c.fullname FROM customers c WHERE c.customer_id = accounts.customer_id",
     "customers has no column fullname. Did you mean full_name?"),
    ("SELECT x FROM nowhere", "nowhere"),
    ("accounts.balanse::VARCHAR", "accounts has no column balanse. Did you mean balance?"),
    ("CASE WHEN", "syntax error"),
    ("'a'); DROP TABLE accounts; --", "syntax error"),
    ("'a', 'b'", "must give one value"),
    ("SELECT count(*)::VARCHAR FROM read_csv('/etc/passwd')", "Cannot access file"),
    ("now()::VARCHAR", "now() can give a different answer"),
    ("current_date::VARCHAR", "current_date() can give a different answer"),
    ("random()::VARCHAR", "random() can give a different answer"),
    ("age(TIMESTAMP '2020-01-01')::VARCHAR", "age() with one date can give a different answer"),
    ("SELECT card_type FROM cards LIMIT 1", "LIMIT without ORDER BY can give a different answer"),
    ("SELECT first(card_type) FROM cards", "first() can give a different answer"),
])
def test_unsafe_or_wrong_sql_is_refused(bench, logic, expected):
    row = bench.edit("Columns", {"Transformation logic": logic}, PHONE)
    [problem] = problems(bench)
    assert problem.startswith(f"Columns, row {row}: customer_phone:")
    assert expected in problem


@pytest.mark.parametrize("logic", [
    "CAST(accounts.account_id - 1 AS VARCHAR)",
    "strftime(accounts.updated_at, '%Y-%m')",
    "CAST(date_trunc('month', accounts.updated_at) AS VARCHAR)",
    "SELECT card_type FROM cards k WHERE k.account_id = accounts.account_id ORDER BY card_id LIMIT 1",
    "WITH c AS (SELECT * FROM customers) SELECT c.phone FROM c WHERE c.customer_id = accounts.customer_id",
    "accounts.account_type -- a comment at the end",
    "accounts.account_type;",
])
def test_repeatable_sql_is_accepted(bench, logic):
    bench.edit("Columns", {"Transformation logic": logic}, PHONE)
    assert main(["check"]) == 0


def test_a_fixed_value_must_fit_its_type(bench):
    bench.edit("Columns", {"Data type": "DATE"}, "dim_account_customer.currency")
    assert "'INR' is not a valid DATE" in problems(bench)[0]


def test_an_unknown_source_table_is_found(bench):
    bench.edit("Sources", {"Source table": "customer"}, row=4)
    assert "no table customer. Did you mean customers?" in problems(bench)[0]


def test_sql_that_finds_two_values_for_a_row_names_the_rule(bench):
    row = bench.edit("Columns", {"Transformation logic": "SELECT c.phone FROM customers c"}, PHONE)
    [problem] = problems(bench)
    assert problem == f"Columns, row {row}: customer_phone: More than one row returned by a subquery used as an expression"


def test_sql_that_fails_on_the_data_names_the_rule(bench):
    row = bench.edit("Columns", {"Transformation logic": "CAST(accounts.account_type AS INTEGER)::VARCHAR"}, PHONE)
    [problem] = problems(bench)
    assert problem.startswith(f"Columns, row {row}: customer_phone: Could not convert string")


def test_a_row_key_must_be_unique(bench):
    bench.edit("Targets", {"Row key": "customer_id"}, row=2)
    assert "does not identify each row of accounts" in problems(bench)[0]


def test_the_command_line_reports_problems(bench, capsys):
    bench.edit("Columns", {"Source column": "acount_type"}, "dim_account_customer.account_type")
    assert main(["run"]) == 1
    assert "1 problem(s). No data was changed" in capsys.readouterr().err
