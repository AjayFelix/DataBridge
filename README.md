# DataBridge

[![CI](https://github.com/AjayFelix/DataBridge/actions/workflows/ci.yml/badge.svg)](https://github.com/AjayFelix/DataBridge/actions/workflows/ci.yml)

DataBridge migrates a PostgreSQL database to DuckDB by following an **Excel
mapping sheet**. The sheet says where each target column comes from and which rule
applies. Change the sheet, and the next run changes the result, with no change to
the code.

![The Columns sheet: each row maps one target column with a Key, Direct, Fixed or SQL rule](docs/sheet-columns.png)

It is also **idempotent**: running it twice gives the same result as running it
once.

Built by [Ajay Felix](https://ajayfelix.dev).

## The mapping sheet

Simple columns use a keyword. Complex ones use SQL.

| Rule | What it does | Example |
| --- | --- | --- |
| **Direct** | Copies a source column | `accounts.account_type` |
| **Fixed** | Puts the same value in every row | `INR` |
| **SQL** | Everything else: lookups, code translation, masking, calculations | `CAST(transactions.booked_at AS DATE)` |
| **Key** | Gives each row a number that never changes | |

Two smaller sheets describe the tables. **Targets** says what one row stands for:

![The Targets sheet: dim_account_customer has one row per account, fact_transactions one row per transaction](docs/sheet-targets.png)

**Sources** names the column that records when a row last changed, so that later
runs can read only what is new:

![The Sources sheet: six source tables, each with its changed-at column](docs/sheet-sources.png)

[Download the example sheet](mapping/banking.xlsx), or start your own from
[the blank template](mapping/template.xlsx). Both have a Guide sheet that explains
every column.

### Mistakes are caught before any data moves

DataBridge compares the whole sheet with the source database first, and reports
every problem with its row number:

```
$ databridge check
The mapping sheet has 3 problem(s). No data was changed.
  Columns, row 5: customer_phone: customers has no column fone. Did you mean phone?
  Columns, row 8: account_type: accounts has no column acount_type. Did you mean account_type?
  Columns, row 14: transaction_date: now() can give a different answer on each run, so a repeat run would change the data
```

The SQL in the sheet can only read. It cannot open files or change tables.

## Try it

You need Python 3.11 or later and a running PostgreSQL.

```bash
git clone https://github.com/AjayFelix/DataBridge.git
cd DataBridge
python3 -m venv .venv && source .venv/bin/activate
pip install -e .

createdb databridge
cp .env.example .env                  # edit POSTGRES_DSN if you need a user or password

python scripts/source_db.py create    # an invented bank with 75,000 transactions
databridge run
```

Run it again, and nothing happens, because nothing changed. Then move the source on
by a day, with new, corrected and deleted rows:

```bash
databridge run
python scripts/source_db.py next-day
databridge run
```

```
read        26 rows from customers (changed rows only)
read         4 rows from accounts (changed rows only)
dim_account_customer: 3 inserted, 31 updated, 0 removed, 7,966 unchanged, 0 rejected
fact_transactions: 424 inserted, 10 updated, 5 removed, 74,956 unchanged, 5 rejected
473 rows changed
```

`databridge` exits with 0 on success, 1 when the sheet or the totals are wrong and 2
when it cannot run, so a scheduler can act on the result.

### Open the dashboard

```bash
streamlit run app.py
```

The **Mapping** page draws the sheet as a bridge. Each cable runs from a source table to
a target column that it feeds, and its color shows the rule. The cables are worked out from
the SQL itself, not from the notes in the sheet.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/bridge-dark.png">
  <img alt="The Mapping page: colored cables run from customers, accounts, branches and cards to the ten columns of dim_account_customer" src="docs/bridge-light.png">
</picture>

The **Run** page shows what the last run changed, and why rows were rejected.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/run-dark.png">
  <img alt="The Run page: rows inserted, updated, removed, unchanged and rejected for each table, and the reasons for each rejection" src="docs/run-light.png">
</picture>

The **Explore** page previews the result and answers read-only SQL.

## How it works

```mermaid
flowchart LR
    XL[/Mapping sheet/] --> CK{Check}
    PG[(PostgreSQL)] --> CK
    CK -->|no problems| EX[Read<br>changed rows]
    EX --> BU[Apply<br>the rules]
    BU --> GO[(Target tables)]
    BU --> RJ[(Rejected rows)]
```

| Requirement | How it is met |
| --- | --- |
| A repeat run changes nothing | Targets are worked out from the source and the sheet alone, then compared with what is there. Only differences are written. |
| A failure leaves nothing half done | Rows, keys, rejected rows and the "read up to here" marker are saved in one transaction. |
| Keys stay the same | Each row keeps the key it was first given, even after a full reload. |
| A changed lookup reaches every row | Renaming a branch updates all its accounts, although the accounts did not change. |
| Deleted rows are noticed | A deletion leaves no trace in a changed-at column, so row counts are compared too. If they differ, the table is read again in full. |
| Money is exact | Amounts stay `DECIMAL` from end to end. A value that would be rounded is rejected. |
| Nothing goes missing | Loaded and rejected rows must add up to the source, and so must the amounts. If not, nothing is saved. |

A row with a missing or invalid value goes to the table `rejected_rows` with the
reason. The example data has faults on purpose: accounts with an unknown status code,
and transactions with no type.

## DataBridge and Pipeshift

I built two migration projects that answer different questions.

| | DataBridge | [Pipeshift](https://github.com/AjayFelix/Pipeshift) |
| --- | --- | --- |
| Question | How do you migrate without writing new code for each table? | How do you prove a large migration is correct? |
| Transformation | Written in an Excel mapping sheet | Written in Python and SQL |
| Loading | Only what changed | Everything, on each run |
| Bad data | Held back, with a reason for each row | Any difference fails the run |
| Data | An invented bank, 75,000 transactions | A public dataset, 10.6 million rows |
| Target | DuckDB | DuckDB or MotherDuck |

## Limits

- A row that is changed without updating its changed-at column is missed until the
  next `databridge run --full`.
- Rules are worked out for the whole table on each run. Only reading from PostgreSQL
  is incremental.
- A target that is taken out of the sheet stays in DuckDB until you drop it.

## Tests

```bash
pip install -e ".[dev]"
pytest
```

The tests create a temporary `databridge_test` database and remove it afterwards. If
your PostgreSQL needs a login, set
`DATABRIDGE_TEST_SERVER=postgresql://user:password@localhost:5432`.

All people, phone numbers and amounts in the example are invented. The dashboard uses
the IBM Plex fonts, included under the [SIL Open Font License](static/fonts/OFL.txt).

## License

MIT
