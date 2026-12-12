-- Durable backup of individual floorsheet trades. Additive and safe to run more than once.
-- The engine runs the same statements itself; apply manually if its database user has no DDL right.

BEGIN;

CREATE TABLE IF NOT EXISTS floorsheet_trades (
    trade_date    date         NOT NULL,
    contract_no   varchar(18)  NOT NULL,
    ord           bigint       NOT NULL,
    sn            integer      NOT NULL DEFAULT 0,
    symbol        varchar(20)  NOT NULL,
    buyer         varchar(10)  NOT NULL,
    seller        varchar(10)  NOT NULL,
    qty           bigint       NOT NULL,
    rate_c        bigint       NOT NULL,
    amount_c      bigint       NOT NULL,
    seen_at       timestamptz  NOT NULL,
    seen_since    timestamptz,
    session_type  varchar(16),
    backed_up_at  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (trade_date, contract_no)
);

CREATE TABLE IF NOT EXISTS floorsheet_meta (
    key         text         PRIMARY KEY,
    value       text         NOT NULL,
    trade_date  date,
    updated_at  timestamptz  NOT NULL DEFAULT now()
);

COMMIT;
