PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    supplier_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('local', 'live')),
    total INTEGER NOT NULL,
    phase TEXT NOT NULL DEFAULT 'seeded',
    created_at TEXT NOT NULL,
    elapsed_ms REAL,
    agent_status TEXT NOT NULL DEFAULT 'idle',
    agent_summary TEXT NOT NULL DEFAULT '',
    agent_evidence TEXT NOT NULL DEFAULT '[]',
    agent_source TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS beneficiaries (
    run_id TEXT NOT NULL REFERENCES runs,
    supplier_id TEXT NOT NULL,
    current_version INTEGER NOT NULL,
    PRIMARY KEY (run_id, supplier_id)
);

CREATE TABLE IF NOT EXISTS invoices (
    run_id TEXT NOT NULL REFERENCES runs,
    invoice_id TEXT NOT NULL,
    supplier_id TEXT NOT NULL,
    shipment_ref TEXT NOT NULL,
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    approved_version INTEGER NOT NULL,
    PRIMARY KEY (run_id, invoice_id),
    FOREIGN KEY (run_id, supplier_id) REFERENCES beneficiaries
);

CREATE TABLE IF NOT EXISTS receipts (
    run_id TEXT NOT NULL,
    invoice_id TEXT NOT NULL,
    released_version INTEGER NOT NULL,
    released_at TEXT NOT NULL,
    PRIMARY KEY (run_id, invoice_id),
    FOREIGN KEY (run_id, invoice_id) REFERENCES invoices
);

CREATE TABLE IF NOT EXISTS mcp_receipts (
    run_id TEXT PRIMARY KEY REFERENCES runs,
    receipt TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    sequence INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs,
    time TEXT NOT NULL,
    kind TEXT NOT NULL,
    message TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS events_by_run ON events(run_id, sequence);
CREATE INDEX IF NOT EXISTS invoices_by_supplier ON invoices(run_id, supplier_id);
