#!/usr/bin/env python3
"""Импорт дневных событий глэмпинга «На Краю Земли» (CRM/сквозная аналитика).

Python 3 stdlib (sqlite3), без тяжёлых зависимостей.

Модель (см. schema.sql / README.md):
  события -> события-дедуп (events) -> leads / visits / bookings / payments

Правила дедупликации:
  1. Повтор одного и того же события (source, external_id, type, payload_hash)
     игнорируется: повторный запуск и повторная доставка не меняют цифры.
  2. Заявка (lead) идентифицируется парой (source, external_id): «ВК1:42» и
     «ВК2:42» — это РАЗНЫЕ заявки, несмотря на одинаковый внешний ID 42.
  3. Визит V1, пришедший раньше/позже формы F1, привязывается к заявке В
     (по form_id в событии визита или по visit_id в событии формы).
  4. Первая предоплата P1 считается один раз на бронь (DISTINCT booking_id,
     kind='prepay'); повторная доставка P1 игнорируется (payment_id PK).
     Доплата P2 (kind='extra') не считается «первой предоплатой».
  5. Бронь B2, отменённая до оплаты (status='cancelled'), не даёт ни
     проданных домо-ночей, ни первой предоплаты.
  6. Порядок событий не важен: все сущности upsert-ятся, сводка считается
     из таблиц, а не из потока событий.

Запуск:
  python3 etl.py --db crm.db --input events-base.jsonl --day 2026-12-20
  python3 etl.py --db crm.db --input events-base.jsonl --day 2026-12-20 --summary
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

SCHEMA_SQL = """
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
"""

DAY_SUMMARY_SQL = """
WITH prepay_bookings AS (
    SELECT DISTINCT p.booking_id
    FROM payments p
    JOIN bookings b ON b.booking_id = p.booking_id
    WHERE p.kind = 'prepay'
      AND b.status = 'active'
      AND p.day = :day
)
SELECT
    (SELECT COUNT(*) FROM leads WHERE day = :day) AS unique_leads,
    (SELECT COUNT(*) FROM prepay_bookings) AS first_prepayments,
    (SELECT COALESCE(SUM(nights), 0) FROM bookings WHERE status = 'active' AND day = :day) AS sold_dome_nights;
"""


def payload_hash(payload: dict) -> str:
    return hashlib.sha1(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def day_of(ts: str) -> str:
    return (ts or "")[:10]


def lead_id_for(source: str, external_id: str) -> str:
    return f"{source}:{external_id}"


class ETL:
    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(SCHEMA_SQL)
        self.name_map: dict[str, str] = {}  # payload имя -> lead_id (заявка А/Б/В)

    # --- low-level upserts -------------------------------------------------

    def _event_key(self, ev: dict) -> tuple:
        return (ev["source"], ev["external_id"], ev["type"], payload_hash(ev.get("payload") or {}))

    def add_event(self, ev: dict) -> bool:
        """Возвращает True, если событие новое (не дубль)."""
        ts = ev.get("ts") or ""
        day = day_of(ts)
        try:
            self.conn.execute(
                "INSERT INTO events (source, external_id, type, payload_hash, ts, day) VALUES (?,?,?,?,?,?)",
                (*self._event_key(ev), ts, day),
            )
            self.conn.commit()
            return True
        except sqlite3.IntegrityError:
            self.conn.commit()
            return False

    def upsert_lead(self, lead_id: str, source: str, external_id: str, kind: str, visit_id: str | None, day: str, ts: str):
        self.conn.execute(
            "INSERT OR REPLACE INTO leads (lead_id, source, external_id, kind, visit_id, day, ts) VALUES (?,?,?,?,?,?,?)",
            (lead_id, source, external_id, kind, visit_id or "", day, ts),
        )

    def resolve_visit_lead(self, visit_id: str, form_id: str | None = None) -> str | None:
        if form_id:
            return lead_id_for("site", form_id)
        row = self.conn.execute("SELECT lead_id FROM leads WHERE visit_id = ?", (visit_id,)).fetchone()
        return row[0] if row else None

    def link_pending_visits(self):
        rows = self.conn.execute("SELECT visit_id FROM visits WHERE lead_id IS NULL OR lead_id = ''").fetchall()
        for (visit_id,) in rows:
            lead = self.resolve_visit_lead(visit_id)
            if lead:
                self.conn.execute("UPDATE visits SET lead_id = ? WHERE visit_id = ?", (lead, visit_id))

    # --- event processors --------------------------------------------------

    def on_lead(self, ev: dict, payload: dict):
        source, ext = ev["source"], ev["external_id"]
        lid = lead_id_for(source, ext)
        name = payload.get("name")
        if name:
            self.name_map[str(name)] = lid
        self.upsert_lead(lid, source, ext, "vk", payload.get("visit_id"), ev_day(ev), ev["ts"])

    def on_form(self, ev: dict, payload: dict):
        source, ext = ev["source"], ev["external_id"]
        lid = lead_id_for(source, ext)
        visit_id = payload.get("visit_id")
        name = payload.get("name")
        if name:
            self.name_map[str(name)] = lid
        self.upsert_lead(lid, source, ext, "form", visit_id, ev_day(ev), ev["ts"])
        if visit_id:
            self.conn.execute(
                "UPDATE visits SET lead_id = ? WHERE visit_id = ?",
                (lid, visit_id),
            )

    def on_visit(self, ev: dict, payload: dict):
        visit_id = ev["external_id"]
        form_id = payload.get("form_id")
        lead = self.resolve_visit_lead(visit_id, form_id)
        self.conn.execute(
            "INSERT OR REPLACE INTO visits (visit_id, lead_id, day, ts) VALUES (?,?,?,?)",
            (visit_id, lead or "", ev_day(ev), ev["ts"]),
        )

    def on_booking(self, ev: dict, payload: dict):
        booking_id = ev["external_id"]
        lead_ref = payload.get("lead") or payload.get("lead_id") or ""
        lead_id = self.name_map.get(str(lead_ref), str(lead_ref))
        nights = int(payload.get("nights") or 0)
        status = payload.get("status") or "active"
        self.conn.execute(
            "INSERT OR REPLACE INTO bookings (booking_id, lead_id, nights, status, day, ts) VALUES (?,?,?,?,?,?)",
            (booking_id, lead_id, nights, status, ev_day(ev), ev["ts"]),
        )
        if status == "cancelled" or payload.get("cancelled"):
            self.conn.execute(
                "INSERT OR REPLACE INTO cancels (booking_id, day, ts) VALUES (?,?,?)",
                (booking_id, ev_day(ev), ev["ts"]),
            )

    def on_payment(self, ev: dict, payload: dict):
        booking_ref = payload.get("booking") or payload.get("booking_id") or ""
        kind = payload.get("kind") or "prepay"
        amount = float(payload.get("amount") or 0)
        self.conn.execute(
            "INSERT OR IGNORE INTO payments (payment_id, booking_id, kind, amount, day, ts) VALUES (?,?,?,?,?,?)",
            (ev["external_id"], str(booking_ref), kind, amount, ev_day(ev), ev["ts"]),
        )

    def on_cancel(self, ev: dict, payload: dict):
        booking_ref = payload.get("booking") or payload.get("booking_id") or ev["external_id"]
        self.conn.execute(
            "INSERT OR REPLACE INTO cancels (booking_id, day, ts) VALUES (?,?,?)",
            (str(booking_ref), ev_day(ev), ev["ts"]),
        )
        self.conn.execute(
            "UPDATE bookings SET status = 'cancelled' WHERE booking_id = ?",
            (str(booking_ref),),
        )

    # --- pipeline ----------------------------------------------------------

    def load_event(self, ev: dict) -> bool:
        if not self.add_event(ev):
            return False
        payload = ev.get("payload") or {}
        typ = ev["type"]
        if typ == "lead":
            self.on_lead(ev, payload)
        elif typ == "form":
            self.on_form(ev, payload)
        elif typ == "visit":
            self.on_visit(ev, payload)
        elif typ == "booking":
            self.on_booking(ev, payload)
        elif typ == "payment":
            self.on_payment(ev, payload)
        elif typ == "cancel":
            self.on_cancel(ev, payload)
        else:
            raise ValueError(f"unknown event type: {typ}")
        self.link_pending_visits()
        self.conn.commit()
        return True

    def load_events(self, events: list[dict]) -> int:
        added = 0
        for ev in events:
            if self.load_event(ev):
                added += 1
        self.link_pending_visits()
        self.conn.commit()
        return added

    def summary(self, day: str) -> dict:
        row = self.conn.execute(DAY_SUMMARY_SQL, {"day": day}).fetchone()
        return {
            "day": day,
            "unique_leads": int(row[0]),
            "first_prepayments": int(row[1]),
            "sold_dome_nights": int(row[2]),
        }


def ev_day(ev: dict) -> str:
    return day_of(ev.get("ts") or "")


def load_jsonl(path: str) -> list[dict]:
    events = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    return events


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True, help="путь к SQLite-файлу (создаётся при необходимости)")
    ap.add_argument("--input", required=True, help="JSONL-файл событий (один день, Москва)")
    ap.add_argument("--day", required=True, help="день сводки, МСК, формат YYYY-MM-DD")
    ap.add_argument("--summary", action="store_true", help="вывести дневную сводку после импорта")
    ap.add_argument("--events", action="store_true", help="вывести число новых (не-дубль) событий")
    args = ap.parse_args(argv)

    db_path = Path(args.db)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    etl = ETL(conn)

    events = load_jsonl(args.input)
    added = etl.load_events(events)
    summary = etl.summary(args.day)

    if args.events:
        print(f"events new={added} total={len(events)}")
    if args.summary or not (args.events):
        print(
            f"day={summary['day']} unique_leads={summary['unique_leads']} "
            f"first_prepayments={summary['first_prepayments']} sold_dome_nights={summary['sold_dome_nights']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
