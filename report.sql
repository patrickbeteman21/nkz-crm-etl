-- report.sql — дневная сводка по уникальным заявкам, первым предоплатам
-- и проданным домо-ночам. Совместимо с SQLite и PostgreSQL.
--
-- Параметры (привязываются вызывающим кодом):
--   :day_start  начало дня по Москве, 'YYYY-MM-DD'
--   :day_end    начало следующего дня, 'YYYY-MM-DD' (или date(:day_start,'+1 day') в SQLite)
--
-- Правила (см. README.md):
--   * заявка = lead_id (source:external_id), дубль события не создаёт новую заявку;
--   * первая предоплата = DISTINCT booking_id c kind='prepay' по активным броням
--     (у отменённой до оплаты брони B2 предоплаты нет и ночи не считаются);
--   * проданные домо-ночи = SUM(nights) по активным броням дня.

WITH day_events AS (
    SELECT source, external_id, type, payload_hash, ts, day
    FROM events
    WHERE ts >= :day_start AND ts < :day_end
),
day_leads AS (
    SELECT l.lead_id
    FROM leads l
    WHERE l.day = :day_start
),
day_bookings AS (
    SELECT booking_id, nights, status
    FROM bookings
    WHERE day = :day_start
),
day_prepay AS (
    SELECT DISTINCT p.booking_id
    FROM payments p
    JOIN day_bookings b ON b.booking_id = p.booking_id
    WHERE p.day = :day_start
      AND p.kind = 'prepay'
      AND b.status = 'active'
)
SELECT
    (SELECT COUNT(*) FROM day_leads) AS unique_leads,
    (SELECT COUNT(*) FROM day_prepay) AS first_prepayments,
    (SELECT COALESCE(SUM(nights), 0) FROM day_bookings WHERE status = 'active') AS sold_dome_nights;
