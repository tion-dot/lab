CREATE TABLE agency (
    code TEXT PRIMARY KEY NOT NULL,
    name TEXT
);
CREATE TABLE award_type (
    code TEXT PRIMARY KEY NOT NULL,
    name TEXT
);
CREATE TABLE recipient (
    uei TEXT PRIMARY KEY NOT NULL,
    name TEXT
);
CREATE TABLE contract (
    award_key TEXT PRIMARY KEY NOT NULL,
    piid TEXT
);
CREATE TABLE contract_transaction (
    transaction_key TEXT PRIMARY KEY NOT NULL,
    award_key TEXT NOT NULL REFERENCES contract(award_key),
    modification_number TEXT,
    action_date DATE NOT NULL,
    last_modified_date TIMESTAMP,
    agency_code TEXT REFERENCES agency(code),
    recipient_uei TEXT REFERENCES recipient(uei),
    award_type_code TEXT REFERENCES award_type(code),
    performance_state TEXT,
    obligation_cents BIGINT,
    offers_received INTEGER CHECK (offers_received >= 0),
    description TEXT
);
