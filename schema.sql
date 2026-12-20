-- schema.sql — DDL дневного хранилища событий глэмпинга «На Краю Земли».
-- Совместимо с SQLite и PostgreSQL (без диалектных конструкций:
-- нет AUTOINCREMENT/SERIAL, IF NOT EXISTS поддерживается обеими СУБД,
-- типы TEXT/INTEGER/REAL — общие; в PG id INTEGER PRIMARY KEY работает
-- как rowid-serial в SQLite для целей этого учебного хранилища).

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    type TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    ts TEXT NOT NULL,
    day TEXT NOT NULL,
    UNIQUE (source, external_id, type, payload_hash)
);

CREATE TABLE IF NOT EXISTS leads (
    lead_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    visit_id TEXT,
    day TEXT NOT NULL,
    ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS visits (
    visit_id TEXT PRIMARY KEY,
    lead_id TEXT,
    day TEXT NOT NULL,
    ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bookings (
    booking_id TEXT PRIMARY KEY,
    lead_id TEXT NOT NULL,
    nights INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    day TEXT NOT NULL,
    ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id TEXT PRIMARY KEY,
    booking_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    amount REAL NOT NULL DEFAULT 0,
    day TEXT NOT NULL,
    ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cancels (
    booking_id TEXT PRIMARY KEY,
    day TEXT NOT NULL,
    ts TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_day ON events (day);
CREATE INDEX IF NOT EXISTS idx_leads_day ON leads (day);
CREATE INDEX IF NOT EXISTS idx_bookings_day_active ON bookings (day, status);
CREATE INDEX IF NOT EXISTS idx_payments_day_kind ON payments (day, kind);
