"""Автотесты etl.py: точные цифры базового набора, идемпотентность,
дубли всех типов событий и произвольный порядок событий (out-of-order).

Запуск:
  python3 -m pytest test_etl.py -v
  python3 -m unittest -v test_etl
"""

import json
import os
import random
import sqlite3
import tempfile
import unittest

import etl

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_EVENTS = os.path.join(BASE_DIR, "events-base.jsonl")
DAY = "2026-12-20"

EXPECTED = {"unique_leads": 3, "first_prepayments": 1, "sold_dome_nights": 2}


def load_events(path: str) -> list[dict]:
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def run_etl(events: list[dict], db_path: str) -> dict:
    conn = sqlite3.connect(db_path)
    try:
        runner = etl.ETL(conn)
        runner.load_events(events)
        return runner.summary(DAY)
    finally:
        conn.close()


def fresh_db() -> str:
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    os.unlink(path)
    return path


class TestEtlBaseNumbers(unittest.TestCase):
    def test_base_numbers_exact(self):
        events = load_events(BASE_EVENTS)
        summary = run_etl(events, fresh_db())
        self.assertEqual(summary["unique_leads"], EXPECTED["unique_leads"])
        self.assertEqual(summary["first_prepayments"], EXPECTED["first_prepayments"])
        self.assertEqual(summary["sold_dome_nights"], EXPECTED["sold_dome_nights"])

    def test_visit_after_form_and_out_of_order_base(self):
        # визит V1 позже формы F1 (как в ТЗ) и оплата/бронь в другом порядке
        events = load_events(BASE_EVENTS)
        order = [3, 4, 5, 0, 1, 6, 8, 7, 9, 2]  # форма/визит до заявок, доплата до брони
        shuffled = [events[i] for i in order]
        summary = run_etl(shuffled, fresh_db())
        self.assertEqual(summary["unique_leads"], EXPECTED["unique_leads"])
        self.assertEqual(summary["first_prepayments"], EXPECTED["first_prepayments"])
        self.assertEqual(summary["sold_dome_nights"], EXPECTED["sold_dome_nights"])


class TestIdempotency(unittest.TestCase):
    def test_second_run_same_numbers(self):
        events = load_events(BASE_EVENTS)
        db = fresh_db()
        first = run_etl(events, db)
        second = run_etl(events, db)
        self.assertEqual(first, second)
        self.assertEqual(first["unique_leads"], EXPECTED["unique_leads"])

    def test_event_table_not_growing(self):
        events = load_events(BASE_EVENTS)
        db = fresh_db()
        conn = sqlite3.connect(db)
        try:
            r1 = etl.ETL(conn).load_events(events)
            r2 = etl.ETL(conn).load_events(events)
        finally:
            conn.close()
        self.assertEqual(r2, 0)  # все события уже были, новых 0
        # в базовом файле 10 строк, но 2 из них — точные повторы (заявка А и P1),
        # поэтому первый прогон принимает 8 новых событий, а не 10.
        self.assertEqual(r1, 8)
        self.assertEqual(r1 + r2, 8)


class TestDuplicates(unittest.TestCase):
    def all_dupes(self, base: list[dict]) -> list[dict]:
        # дубли каждого типа: lead, form, visit, booking, payment, cancel
        dupes = [
            {"ts": "2026-12-20T11:00:00+03:00", "source": "vk1", "external_id": "42", "type": "lead", "payload": {"name": "А"}},
            {"ts": "2026-12-20T11:01:00+03:00", "source": "site", "external_id": "F1", "type": "form", "payload": {"name": "В", "visit_id": "V1"}},
            {"ts": "2026-12-20T11:02:00+03:00", "source": "site", "external_id": "V1", "type": "visit", "payload": {"form_id": "F1"}},
            {"ts": "2026-12-20T11:03:00+03:00", "source": "crm", "external_id": "B1", "type": "booking", "payload": {"lead": "А", "nights": 2}},
            {"ts": "2026-12-20T11:04:00+03:00", "source": "crm", "external_id": "P1", "type": "payment", "payload": {"booking": "B1", "kind": "prepay", "amount": 5000}},
            {"ts": "2026-12-20T11:05:00+03:00", "source": "crm", "external_id": "B2", "type": "cancel", "payload": {"booking": "B2"}},
        ]
        return base + dupes

    def test_duplicates_do_not_change_numbers(self):
        events = self.all_dupes(load_events(BASE_EVENTS))
        summary = run_etl(events, fresh_db())
        self.assertEqual(summary["unique_leads"], EXPECTED["unique_leads"])
        self.assertEqual(summary["first_prepayments"], EXPECTED["first_prepayments"])
        self.assertEqual(summary["sold_dome_nights"], EXPECTED["sold_dome_nights"])

    def test_same_external_id_different_source_is_two_leads(self):
        events = [
            {"ts": "2026-12-20T10:00:00+03:00", "source": "vk1", "external_id": "42", "type": "lead", "payload": {"name": "А"}},
            {"ts": "2026-12-20T10:05:00+03:00", "source": "vk2", "external_id": "42", "type": "lead", "payload": {"name": "Б"}},
        ]
        summary = run_etl(events, fresh_db())
        self.assertEqual(summary["unique_leads"], 2)
        self.assertEqual(summary["first_prepayments"], 0)
        self.assertEqual(summary["sold_dome_nights"], 0)

    def test_cancelled_booking_before_payment_gives_nothing(self):
        events = [
            {"ts": "2026-12-20T10:00:00+03:00", "source": "vk2", "external_id": "42", "type": "lead", "payload": {"name": "Б"}},
            {"ts": "2026-12-20T10:45:00+03:00", "source": "crm", "external_id": "B2", "type": "booking", "payload": {"lead": "Б", "nights": 2, "status": "cancelled"}},
            {"ts": "2026-12-20T11:00:00+03:00", "source": "crm", "external_id": "P9", "type": "payment", "payload": {"booking": "B2", "kind": "prepay", "amount": 1000}},
        ]
        summary = run_etl(events, fresh_db())
        self.assertEqual(summary["first_prepayments"], 0)
        self.assertEqual(summary["sold_dome_nights"], 0)


class TestOutOfOrder(unittest.TestCase):
    def test_random_permutations_same_numbers(self):
        events = load_events(BASE_EVENTS)
        rng = random.Random(20261220)
        for _ in range(25):
            perm = events[:]
            rng.shuffle(perm)
            summary = run_etl(perm, fresh_db())
            self.assertEqual(summary["unique_leads"], EXPECTED["unique_leads"], msg=perm[:3])
            self.assertEqual(summary["first_prepayments"], EXPECTED["first_prepayments"])
            self.assertEqual(summary["sold_dome_nights"], EXPECTED["sold_dome_nights"])

    def test_visit_before_form(self):
        events = [e for e in load_events(BASE_EVENTS) if e["type"] != "form"]
        visit_first = events + [
            {"ts": "2026-12-20T09:58:00+03:00", "source": "site", "external_id": "V1", "type": "visit", "payload": {"form_id": "F1"}},
            {"ts": "2026-12-20T10:10:00+03:00", "source": "site", "external_id": "F1", "type": "form", "payload": {"name": "В", "visit_id": "V1"}},
        ]
        summary = run_etl(visit_first, fresh_db())
        self.assertEqual(summary["unique_leads"], EXPECTED["unique_leads"])
        self.assertEqual(summary["first_prepayments"], EXPECTED["first_prepayments"])
        self.assertEqual(summary["sold_dome_nights"], EXPECTED["sold_dome_nights"])


if __name__ == "__main__":
    unittest.main()
