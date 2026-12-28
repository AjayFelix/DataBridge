-- A small retail-banking source system. Every table records when a row last changed.
DROP TABLE IF EXISTS transactions, cards, accounts, customers, branches, transaction_types CASCADE;

CREATE TABLE branches (
    branch_id    INTEGER PRIMARY KEY,
    branch_name  VARCHAR(100) NOT NULL,
    city         VARCHAR(50)  NOT NULL,
    updated_at   TIMESTAMP    NOT NULL
);

CREATE TABLE transaction_types (
    type_id      INTEGER PRIMARY KEY,
    type_name    VARCHAR(50)  NOT NULL,
    updated_at   TIMESTAMP    NOT NULL
);

CREATE TABLE customers (
    customer_id  INTEGER PRIMARY KEY,
    full_name    VARCHAR(100) NOT NULL,
    phone        VARCHAR(20),
    state        VARCHAR(50)  NOT NULL,
    updated_at   TIMESTAMP    NOT NULL
);

CREATE TABLE accounts (
    account_id   INTEGER PRIMARY KEY,
    customer_id  INTEGER      NOT NULL REFERENCES customers,
    branch_id    INTEGER      NOT NULL REFERENCES branches,
    account_type VARCHAR(20)  NOT NULL,
    status_code  CHAR(1)      NOT NULL,  -- A active, D dormant, F frozen, C closed
    balance      NUMERIC(15,2) NOT NULL,
    updated_at   TIMESTAMP    NOT NULL
);

CREATE TABLE cards (
    card_id      INTEGER PRIMARY KEY,
    account_id   INTEGER      NOT NULL REFERENCES accounts,
    card_type    VARCHAR(20)  NOT NULL,
    is_active    BOOLEAN      NOT NULL,
    updated_at   TIMESTAMP    NOT NULL
);

CREATE TABLE transactions (
    transaction_id BIGINT PRIMARY KEY,
    account_id     INTEGER       NOT NULL REFERENCES accounts,
    type_id        INTEGER       REFERENCES transaction_types,  -- the old system allowed blanks
    amount         NUMERIC(15,2) NOT NULL,
    booked_at      TIMESTAMP     NOT NULL,
    updated_at     TIMESTAMP     NOT NULL
);
CREATE INDEX ON transactions (updated_at);
