CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS billing_accounts (
    id           UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    patient_id   UUID NOT NULL UNIQUE,
    patient_name VARCHAR(200),
    created_at   TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS invoices (
    id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    visit_id         UUID NOT NULL UNIQUE,
    patient_id       UUID NOT NULL,
    status           VARCHAR(30) DEFAULT 'PENDING',
    total_amount     NUMERIC(12,2) DEFAULT 0,
    created_at       TIMESTAMP DEFAULT NOW(),
    finalized_at     TIMESTAMP,
    paid_at          TIMESTAMP
);

CREATE TABLE IF NOT EXISTS charge_items (
    id           UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    invoice_id   UUID NOT NULL REFERENCES invoices(id),
    visit_id     UUID NOT NULL,
    charge_type  VARCHAR(50) NOT NULL,
    description  TEXT,
    amount       NUMERIC(12,2),
    created_at   TIMESTAMP DEFAULT NOW(),
    UNIQUE(visit_id, charge_type)
);
