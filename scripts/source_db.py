"""Create the example source database, or move it on by one day.

    python scripts/source_db.py create      6 tables, 75,000 transactions
    python scripts/source_db.py next-day    new, changed, corrected and deleted rows

All people and amounts are invented. The data is the same every time. It contains a
few faults on purpose, of the kind found in real source systems, so that there is
something to reject.
"""
import argparse
import csv
import io
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2

from databridge.config import get_settings

SCHEMA_SQL = Path(__file__).with_name("schema.sql")
START, END = datetime(2025, 1, 1), datetime(2026, 11, 30)

FIRST_NAMES = """Arun Bala Dinesh Ezhil Ganesh Hari Karthik Lokesh Mani Naveen Prabhu Senthil Vignesh Anand
Bharathi Deepa Harini Kavitha Lakshmi Meena Nithya Priya Revathi Saranya Uma Yamini Rajesh Suresh Vikram Sanjay
Amit Rahul Vijay Ravi Mohan Anita Sunita Pooja Neha Shreya Meera Anjali Rohit Nikhil Arjun Varun""".split()
LAST_NAMES = """Murugan Selvam Pandian Rajan Krishnan Subramanian Natarajan Shanmugam Sundaram Ramasamy
Arumugam Ganapathy Jayaram Lakshmanan Nagarajan Perumal Srinivasan Annamalai Kandasamy Sekar Ganesan Sharma
Verma Gupta Singh Patel Shah Mehta Joshi Rao Reddy Nair Menon Pillai Iyer Das Bose Roy Kapoor""".split()
STATES = {"Tamil Nadu": 40, "Karnataka": 14, "Kerala": 10, "Andhra Pradesh": 9, "Telangana": 8,
          "Maharashtra": 8, "Delhi": 6, "West Bengal": 5}
BRANCHES = [("Chennai Anna Nagar", "Chennai", 9), ("Chennai T. Nagar", "Chennai", 8),
            ("Chennai Adyar", "Chennai", 6), ("Coimbatore RS Puram", "Coimbatore", 6),
            ("Madurai Anna Nagar", "Madurai", 5), ("Trichy Cantonment", "Tiruchirappalli", 4),
            ("Salem Junction", "Salem", 3), ("Bengaluru MG Road", "Bengaluru", 5),
            ("Kochi MG Road", "Kochi", 3), ("Hyderabad HITEC City", "Hyderabad", 4),
            ("Mumbai Fort", "Mumbai", 4), ("Delhi Connaught Place", "New Delhi", 3)]
# name, share of transactions, smallest and largest amount in rupees
TRANSACTION_TYPES = [("UPI Payment", 40, 10, 5_000), ("POS Payment", 14, 50, 20_000),
                     ("ATM Withdrawal", 12, 100, 10_000), ("NEFT Transfer", 10, 500, 200_000),
                     ("IMPS Transfer", 9, 100, 100_000), ("Bill Payment", 7, 100, 8_000),
                     ("Cash Deposit", 5, 500, 50_000), ("RTGS Transfer", 3, 200_000, 900_000)]
ACCOUNT_TYPES = {"Savings": 55, "Current": 20, "Salary": 18, "Fixed Deposit": 7}
STATUS_CODES = {"A": 82, "D": 9, "F": 3, "C": 6}
CARD_TYPES = {"Debit": 60, "RuPay": 25, "Credit": 15}


def pick(rng, weighted: dict):
    return rng.choices(list(weighted), weights=weighted.values())[0]


def rupees(rng, low, high) -> str:
    # Written as paise, never as a float, so the source amounts are exact.
    paise = int(low * 100 * (high / low) ** rng.random())
    return f"{paise // 100}.{paise % 100:02d}"


def some_time(rng) -> datetime:
    return START + timedelta(seconds=rng.randrange(int((END - START).total_seconds())))


def insert(cur, table: str, rows: list[tuple]) -> None:
    buffer = io.StringIO()
    csv.writer(buffer).writerows(rows)
    buffer.seek(0)
    cur.copy_expert(f"COPY {table} FROM STDIN WITH (FORMAT csv, NULL '')", buffer)


def make_transactions(rng, first_id: int, count: int, accounts: int, start: datetime, end: datetime):
    span = int((end - start).total_seconds())
    times = sorted(start + timedelta(seconds=rng.randrange(span)) for _ in range(count))
    types = rng.choices(range(len(TRANSACTION_TYPES)), weights=[t[1] for t in TRANSACTION_TYPES], k=count)
    return [(first_id + i, rng.randint(1, accounts), kind + 1, rupees(rng, *TRANSACTION_TYPES[kind][2:]), at, at)
            for i, (at, kind) in enumerate(zip(times, types, strict=True))]


def existing_tables(cur) -> list[str]:
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() "
                "AND table_name = ANY(%s) ORDER BY 1",
                (["accounts", "branches", "cards", "customers", "transaction_types", "transactions"],))
    return [row[0] for row in cur.fetchall()]


def create(cur, customers=6_500, accounts=8_000, cards=10_000, transactions=75_000) -> None:
    rng = random.Random(42)
    cur.execute(SCHEMA_SQL.read_text())
    insert(cur, "branches", [(i, name, city, START) for i, (name, city, _) in enumerate(BRANCHES, 1)])
    insert(cur, "transaction_types", [(i, t[0], START) for i, t in enumerate(TRANSACTION_TYPES, 1)])
    insert(cur, "customers", [
        (i, f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}", f"00000{i:05d}", pick(rng, STATES),
         some_time(rng))
        for i in range(1, customers + 1)])
    branch_weights = [b[2] for b in BRANCHES]
    insert(cur, "accounts", [
        (i, i if i <= customers else rng.randint(1, customers),
         rng.choices(range(1, len(BRANCHES) + 1), weights=branch_weights)[0],
         pick(rng, ACCOUNT_TYPES), pick(rng, STATUS_CODES), rupees(rng, 500, 2_500_000),
         some_time(rng))
        for i in range(1, accounts + 1)])
    insert(cur, "cards", [(i, rng.randint(1, accounts), pick(rng, CARD_TYPES), rng.random() < 0.65, some_time(rng))
                          for i in range(1, cards + 1)])
    insert(cur, "transactions", make_transactions(rng, 1, transactions, accounts, START, END))

    # Faults: a status code nobody documented, and transactions with no type.
    cur.execute("UPDATE accounts SET status_code = 'X' WHERE account_id IN (17, 230, 4051)")
    cur.execute("UPDATE transactions SET type_id = NULL WHERE transaction_id % 15000 = 7")


def next_day(cur) -> None:
    cur.execute("SELECT max(updated_at), max(transaction_id), (SELECT max(account_id) FROM accounts) "
                "FROM transactions")
    latest, last_id, accounts = cur.fetchone()
    day = (latest + timedelta(days=1)).replace(hour=0, minute=0, second=0)
    rng = random.Random(day.toordinal())
    noon = day + timedelta(hours=12)

    insert(cur, "transactions", make_transactions(rng, last_id + 1, 400, accounts, day, day + timedelta(days=1)))
    moved = rng.sample(range(1, 6_001), 25)
    cur.execute("UPDATE customers SET state = 'Goa', updated_at = %s WHERE customer_id = ANY(%s)", (noon, moved))
    cur.execute("UPDATE accounts SET status_code = 'A', updated_at = %s WHERE status_code = 'X'", (noon,))
    corrected = rng.sample(range(1, last_id), 10)
    cur.execute("UPDATE transactions SET amount = amount + 0.01, updated_at = %s WHERE transaction_id = ANY(%s)",
                (noon, corrected))
    cur.execute("DELETE FROM transactions WHERE transaction_id = ANY(%s)", (rng.sample(range(1, last_id), 5),))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["create", "next-day"])
    parser.add_argument("--replace", action="store_true", help="let 'create' delete tables that already exist")
    args = parser.parse_args()
    try:
        connection = psycopg2.connect(get_settings().postgres_dsn)
    except psycopg2.OperationalError as error:
        sys.exit(f"source_db: {error}")
    with connection, connection.cursor() as cursor:
        found = existing_tables(cursor)
        if args.command == "next-day":
            next_day(cursor)
        elif found and not args.replace:
            sys.exit(f"source_db: this database already has {', '.join(found)}. Nothing was changed. "
                     "Use another database, or add --replace to delete these tables.")
        else:
            create(cursor)
        cursor.execute("SELECT count(*), max(updated_at)::date FROM transactions")
        print("source database: {:,} transactions up to {}".format(*cursor.fetchone()))
    connection.close()
