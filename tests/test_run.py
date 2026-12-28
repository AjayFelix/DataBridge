"""Loading, repeating, updating, rejecting and failing."""
from decimal import Decimal

import pytest
import source_db

from databridge import engine
from databridge.cli import main
from databridge.config import get_settings


def run(**options):
    return engine.run(progress=lambda _: None, **options)


def published(result):
    return {p.table: p for p in result.published}


def test_the_sheet_decides_the_result(bench):
    run()
    bench.edit("Columns", {"Target column": "client", "Data type": "VARCHAR(5)", "Rule": "Fixed",
                           "Transformation logic": "same"}, "dim_account_customer.customer_name")
    run()
    assert bench.query("SELECT DISTINCT client FROM dim_account_customer") == [("same",)]


def test_a_new_source_column_can_be_mapped_later(bench):
    run()
    bench.source("ALTER TABLE accounts ADD COLUMN nickname TEXT DEFAULT ''")
    bench.edit("Columns", {"Transformation logic": "accounts.nickname"}, "dim_account_customer.customer_phone")
    run()
    # An empty text is not a blank value.
    assert bench.query("SELECT DISTINCT customer_phone FROM dim_account_customer") == [("",)]


# Idempotency

def test_a_repeat_run_changes_nothing(bench):
    run()
    before = bench.contents()
    result = run()
    assert result.changed == 0
    assert bench.contents() == before


def test_changed_rows_only_gives_the_same_result_as_reading_everything(bench):
    run()
    bench.source(source_db.next_day)
    run()
    incremental = bench.contents()
    assert run(full=True).changed == 0
    assert bench.contents() == incremental


def test_a_failed_run_leaves_everything_as_it_was(bench, monkeypatch):
    run()
    before = bench.contents()
    markers = bench.query("SELECT * FROM internal.markers ORDER BY ALL")
    bench.source(source_db.next_day)
    with monkeypatch.context() as patch:
        patch.setattr(engine, "_record", lambda *_: 1 / 0)  # the last step before saving
        with pytest.raises(ZeroDivisionError):
            run()
    assert bench.contents() == before
    assert bench.query("SELECT * FROM internal.markers ORDER BY ALL") == markers
    assert run().changed > 0


def test_keys_survive_a_full_reload_and_a_rejection(bench):
    run()
    key = "SELECT account_sk FROM dim_account_customer WHERE account_id = 100"
    [(before,)] = bench.query(key)
    bench.source("UPDATE accounts SET status_code = 'X', updated_at = now() WHERE account_id = 100")
    run()
    assert bench.query(key) == []
    bench.source("UPDATE accounts SET status_code = 'A', updated_at = now() WHERE account_id = 100")
    run(full=True)
    assert bench.query(key) == [(before,)]


# What changed

def test_only_changed_rows_are_read_and_written(bench):
    run()
    bench.source("UPDATE transactions SET amount = 5, updated_at = '2027-01-01' WHERE transaction_id = 50")
    result = run()
    assert {e.table: e.full for e in result.extracted}["transactions"] is False
    assert {e.table: e.read for e in result.extracted}["transactions"] <= 2
    fact = published(result)["fact_transactions"]
    assert (fact.inserted, fact.updated, fact.removed) == (0, 1, 0)


def test_a_change_in_a_lookup_table_reaches_the_rows_that_use_it(bench):
    run()
    bench.source("UPDATE branches SET branch_name = 'Moved', updated_at = now() WHERE branch_id = 1")
    updated = published(run())["dim_account_customer"].updated
    assert updated == bench.query("SELECT count(*) FROM dim_account_customer WHERE branch_name = 'Moved'")[0][0] > 0


def test_a_row_deleted_from_the_source_is_removed(bench):
    run()
    bench.source("DELETE FROM transactions WHERE transaction_id = 50")
    assert published(run())["fact_transactions"].removed == 1


def test_a_row_with_the_same_time_as_the_last_one_read_is_not_missed(bench):
    run()
    bench.source("INSERT INTO transactions SELECT 999999, 1, 1, 10, booked_at, updated_at "
                 "FROM transactions ORDER BY updated_at DESC LIMIT 1")
    assert published(run())["fact_transactions"].inserted == 1


# Correctness

def test_money_is_exact(bench):
    bench.source("UPDATE transactions SET amount = 0.10")
    run()
    [(total, kind)] = bench.query("SELECT sum(amount), typeof(any_value(amount)) FROM fact_transactions")
    [(count,)] = bench.query("SELECT count(*) FROM fact_transactions")
    assert (total, kind) == (Decimal("0.10") * count, "DECIMAL(15,2)")


def test_phone_numbers_are_masked(bench):
    run()
    assert bench.query("SELECT count(*) FROM dim_account_customer WHERE customer_phone NOT LIKE '******____'") == [(0,)]


def test_bad_rows_are_held_back_with_a_reason(bench):
    run()
    assert bench.query("SELECT row_key, column_name, problem FROM rejected_rows "
                       "WHERE target_table = 'dim_account_customer' ORDER BY ALL") == [
        (key, "account_status", "required, but blank") for key in ("17", "230", "4051")]
    [(missing_type,)] = bench.query("SELECT count(*) FROM rejected_rows WHERE column_name = 'transaction_type'")
    assert missing_type == 2
    [(loaded,)] = bench.query("SELECT count(*) FROM fact_transactions")
    [(held,)] = bench.query("SELECT count(DISTINCT row_key) FROM rejected_rows WHERE target_table = 'fact_transactions'")
    assert loaded + held == 2_000


def test_a_corrected_row_leaves_the_rejected_list(bench):
    run()
    bench.source("UPDATE accounts SET status_code = 'A', updated_at = now() WHERE status_code = 'X'")
    run()
    assert bench.query("SELECT * FROM rejected_rows WHERE target_table = 'dim_account_customer'") == []
    assert bench.query("SELECT * FROM rejected_rows WHERE column_name = 'account_sk'") == []


@pytest.mark.parametrize(("change", "problem"), [
    ({"Data type": "DECIMAL(15,1)"}, "does not fit DECIMAL(15,1) exactly"),
    ({"Data type": "INTEGER"}, "does not fit INTEGER exactly"),
    ({"Data type": "DECIMAL(4,2)"}, "not a valid DECIMAL(4,2)"),
])
def test_amounts_are_never_rounded_silently(bench, change, problem):
    bench.source("UPDATE transactions SET amount = 12345.67")
    bench.edit("Columns", change, "fact_transactions.amount")
    run()
    assert bench.query("SELECT count(*) FROM fact_transactions") == [(0,)]
    assert (problem,) in bench.query("SELECT DISTINCT problem FROM rejected_rows WHERE column_name = 'amount'")


def test_text_that_is_too_long_is_not_cut(bench):
    bench.edit("Columns", {"Data type": "VARCHAR(5)"}, "dim_account_customer.account_type")
    run()
    assert ("too long for VARCHAR(5)",) in bench.query("SELECT DISTINCT problem FROM rejected_rows")


def test_a_run_that_does_not_balance_is_not_saved(bench, monkeypatch, capsys):
    from databridge.source import Snapshot
    monkeypatch.setattr(Snapshot, "total", lambda *_: Decimal("1.00"))
    assert main(["run"]) == 1
    assert "do not balance" in capsys.readouterr().err
    assert bench.query("SELECT * FROM internal.runs") == []


def test_customer_data_is_not_left_in_staging(bench):
    run()
    assert list(get_settings().staging_dir.iterdir()) == []


def test_an_unreachable_source_is_explained(bench, monkeypatch, capsys):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql://localhost:1/none")
    assert main(["run"]) == 2
    assert "databridge:" in capsys.readouterr().err
