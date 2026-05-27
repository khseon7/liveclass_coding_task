import json
import os
import random
import signal
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg2
from faker import Faker
from psycopg2.extras import Json


fake = Faker()

EVENT_TYPES = ["click", "purchase", "error", "page_view"]
ERROR_CATALOG = {
    "auth": [
        ("E401", "Authentication failed"),
        ("E403", "Permission denied"),
        ("E440", "Session expired"),
    ],
    "payment": [
        ("E402", "Payment required"),
        ("E451", "Payment gateway timeout"),
        ("E452", "Card declined"),
    ],
    "network": [
        ("E503", "Upstream unavailable"),
        ("E504", "Gateway timeout"),
        ("E461", "Connection reset by peer"),
    ],
    "resource": [
        ("E404", "Resource not found"),
        ("E429", "Too many requests"),
        ("E460", "Invalid request payload"),
    ],
}
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.08"))
SLEEP_SECONDS = float(os.getenv("EVENT_INTERVAL_SECONDS", "1"))
CONNECT_BASE_DELAY = float(os.getenv("DB_RETRY_BASE_DELAY_SECONDS", "1"))
CONNECT_MAX_DELAY = float(os.getenv("DB_RETRY_MAX_DELAY_SECONDS", "30"))
MAX_BACKOFF_JITTER = float(os.getenv("DB_RETRY_JITTER_SECONDS", "0.2"))
ERROR_PROFILE = os.getenv("ERROR_PROFILE", "uniform").lower()
ERROR_RATE_BASE = float(os.getenv("ERROR_RATE_BASE", str(ERROR_RATE)))
ERROR_RATE_PEAK = float(os.getenv("ERROR_RATE_PEAK", "0.25"))
ERROR_PEAK_WINDOWS = os.getenv("ERROR_PEAK_WINDOWS", "09-11,20-22")
BURST_CHANCE = float(os.getenv("BURST_CHANCE", "0.03"))
BURST_DURATION_MIN_SECONDS = int(os.getenv("BURST_DURATION_MIN_SECONDS", "30"))
BURST_DURATION_MAX_SECONDS = int(os.getenv("BURST_DURATION_MAX_SECONDS", "120"))
BURST_ERROR_RATE = float(os.getenv("BURST_ERROR_RATE", str(ERROR_RATE_PEAK)))
GENERATION_MODE = os.getenv("GENERATION_MODE", "stream").lower()
BACKFILL_DAYS = int(os.getenv("BACKFILL_DAYS", "7"))
BACKFILL_EVENTS_PER_DAY = int(os.getenv("BACKFILL_EVENTS_PER_DAY", "1500"))
BACKFILL_TOTAL_EVENTS = int(os.getenv("BACKFILL_TOTAL_EVENTS", "0"))
BACKFILL_SLEEP_SECONDS = float(os.getenv("BACKFILL_SLEEP_SECONDS", "0"))
ERROR_CATEGORY_WEIGHTS = os.getenv("ERROR_CATEGORY_WEIGHTS", "auth:60,payment:25,network:10,resource:5")

RUNNING = True
BURST_END_TS = 0.0

def parse_category_weights(raw):
    categories = list(ERROR_CATALOG.keys())
    weight_map = {}
    for token in raw.split(","):
        token = token.strip()
        if ":" not in token:
            continue
        try:
            cat, w = token.split(":", 1)
            cat = cat.strip()
            if cat in ERROR_CATALOG:
                weight_map[cat] = float(w.strip())
        except ValueError:
            continue
    return (
        [weight_map.get(c, 1.0) for c in categories],
        categories,
    )


CATEGORY_WEIGHTS, CATEGORY_KEYS = parse_category_weights(ERROR_CATEGORY_WEIGHTS)


if BURST_DURATION_MIN_SECONDS > BURST_DURATION_MAX_SECONDS:
    BURST_DURATION_MIN_SECONDS, BURST_DURATION_MAX_SECONDS = (
        BURST_DURATION_MAX_SECONDS,
        BURST_DURATION_MIN_SECONDS,
    )


def handle_shutdown_signal(signum, _frame):
    global RUNNING
    signal_name = signal.Signals(signum).name
    print(f"[SYSTEM] Received {signal_name}. Graceful shutdown started.")
    RUNNING = False


def register_signal_handlers():
    signal.signal(signal.SIGINT, handle_shutdown_signal)
    signal.signal(signal.SIGTERM, handle_shutdown_signal)


def build_db_config():
    return {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "user": os.getenv("DB_USER", "user"),
        "password": os.getenv("DB_PASSWORD", "password"),
        "dbname": os.getenv("DB_NAME", "event_store"),
    }


def clamp_probability(value):
    return max(0.0, min(1.0, value))


def parse_peak_windows(raw_windows):
    windows = []
    for token in raw_windows.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue

        try:
            start_str, end_str = cleaned.split("-")
            start_hour = int(start_str)
            end_hour = int(end_str)
            if 0 <= start_hour <= 23 and 0 <= end_hour <= 23:
                windows.append((start_hour, end_hour))
        except ValueError:
            continue

    return windows


PEAK_WINDOWS = parse_peak_windows(ERROR_PEAK_WINDOWS)


def is_peak_hour(now_local):
    if not PEAK_WINDOWS:
        return False

    hour = now_local.hour
    for start_hour, end_hour in PEAK_WINDOWS:
        if start_hour <= end_hour:
            if start_hour <= hour < end_hour:
                return True
        else:
            if hour >= start_hour or hour < end_hour:
                return True

    return False


def compute_error_rate(event_time_utc):
    global BURST_END_TS

    now_ts = event_time_utc.timestamp()
    now_local = event_time_utc.astimezone().replace(tzinfo=None)
    error_rate = ERROR_RATE_BASE

    if ERROR_PROFILE in ("time_window", "hybrid") and is_peak_hour(now_local):
        error_rate = max(error_rate, ERROR_RATE_PEAK)

    if ERROR_PROFILE in ("burst", "hybrid"):
        if now_ts < BURST_END_TS:
            error_rate = max(error_rate, BURST_ERROR_RATE)
        elif random.random() < BURST_CHANCE:
            duration = random.randint(BURST_DURATION_MIN_SECONDS, BURST_DURATION_MAX_SECONDS)
            BURST_END_TS = now_ts + duration
            error_rate = max(error_rate, BURST_ERROR_RATE)
            print(
                f"[PROFILE] Burst mode triggered for {duration}s "
                f"(rate={clamp_probability(error_rate):.2f})."
            )

    return clamp_probability(error_rate)


def choose_event_type(event_time_utc):
    if random.random() < compute_error_rate(event_time_utc):
        return "error"

    return random.choice([event for event in EVENT_TYPES if event != "error"])


def random_attributes(event_type):
    base = {
        "session_id": fake.uuid4(),
        "device": random.choice(["mobile", "desktop", "tablet"]),
        "country": fake.country_code(),
    }

    if event_type == "click":
        base.update(
            {
                "button_id": random.choice(["signup", "purchase_now", "add_to_cart", "help"]),
                "page": random.choice(["/home", "/products", "/checkout", "/pricing"]),
            }
        )
    elif event_type == "purchase":
        base.update(
            {
                "order_id": fake.uuid4(),
                "amount": round(random.uniform(10, 400), 2),
                "currency": random.choice(["USD", "KRW", "EUR"]),
            }
        )
    elif event_type == "error":
        error_category = random.choices(CATEGORY_KEYS, weights=CATEGORY_WEIGHTS, k=1)[0]
        error_code, message = random.choice(ERROR_CATALOG[error_category])
        base.update(
            {
                "error_category": error_category,
                "error_code": error_code,
                "error_subtype": message.lower().replace(" ", "_"),
                "message": message,
                "severity": random.choice(["low", "medium", "high"]),
            }
        )
    elif event_type == "page_view":
        base.update(
            {
                "page": random.choice(["/home", "/products", "/blog", "/pricing", "/support"]),
                "duration_seconds": random.randint(1, 180),
                "referrer": random.choice(["google", "direct", "newsletter", "social"]),
            }
        )

    return base


def create_event():
    event_time = datetime.now(timezone.utc)
    return create_event_at(event_time)


def create_event_at(event_time):
    event_type = choose_event_type(event_time)
    return {
        "event_id": str(uuid4()),
        "user_id": f"user_{random.randint(1, 2000):04d}",
        "event_type": event_type,
        "event_time": event_time,
        "attributes": random_attributes(event_type),
    }


def connect_with_retry(config):
    attempt = 0
    while RUNNING:
        try:
            conn = psycopg2.connect(**config)
            conn.autocommit = True
            print("[DB] Connected successfully.")
            return conn
        except psycopg2.OperationalError as exc:
            delay = min(CONNECT_MAX_DELAY, CONNECT_BASE_DELAY * (2 ** attempt))
            jitter = random.uniform(0, MAX_BACKOFF_JITTER)
            wait_seconds = round(delay + jitter, 2)
            print(
                f"[DB] Connection failed: {exc}. "
                f"Retrying in {wait_seconds}s (attempt={attempt + 1})."
            )
            time.sleep(wait_seconds)
            attempt += 1

    raise RuntimeError("Shutdown requested while waiting for database connection.")


def insert_event(conn, event):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO event_logs (event_id, user_id, event_type, event_time, attributes)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                event["event_id"],
                event["user_id"],
                event["event_type"],
                event["event_time"],
                Json(event["attributes"]),
            ),
        )
        return cur.rowcount == 1


def run_stream(conn):
    success_count = 0
    fail_count = 0

    while RUNNING:
        event = create_event()
        try:
            inserted = insert_event(conn, event)
            if inserted:
                success_count += 1
                print(
                    f"[OK] #{success_count} event_id={event['event_id']} user={event['user_id']} "
                    f"type={event['event_type']} time={event['event_time'].isoformat()} "
                    f"attrs={json.dumps(event['attributes'])}"
                )
            else:
                print(f"[SKIP] duplicate event_id={event['event_id']}")
        except Exception as exc:  # pylint: disable=broad-except
            fail_count += 1
            print(f"[ERROR] insert failed (failures={fail_count}): {exc}")
            try:
                conn.close()
            except Exception:  # pylint: disable=broad-except
                pass
            if RUNNING:
                conn = connect_with_retry(build_db_config())

        if RUNNING:
            time.sleep(SLEEP_SECONDS)

    return conn


def random_backfill_event_time():
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(days=max(1, BACKFILL_DAYS))
    window_seconds = max((end_time - start_time).total_seconds(), 1.0)
    offset_seconds = random.uniform(0, window_seconds)
    return start_time + timedelta(seconds=offset_seconds)


def compute_backfill_total_events():
    if BACKFILL_TOTAL_EVENTS > 0:
        return BACKFILL_TOTAL_EVENTS

    return max(1, BACKFILL_DAYS * BACKFILL_EVENTS_PER_DAY)


def run_backfill(conn):
    total_events = compute_backfill_total_events()
    inserted_count = 0
    fail_count = 0
    print(
        f"[BACKFILL] Start mode: days={BACKFILL_DAYS}, "
        f"events_per_day={BACKFILL_EVENTS_PER_DAY}, total={total_events}"
    )

    for idx in range(total_events):
        if not RUNNING:
            break

        event = create_event_at(random_backfill_event_time())
        try:
            if insert_event(conn, event):
                inserted_count += 1

            progress = idx + 1
            if progress % 200 == 0 or progress == total_events:
                print(
                    f"[BACKFILL] progress={progress}/{total_events} "
                    f"inserted={inserted_count} failed={fail_count}"
                )
        except Exception as exc:  # pylint: disable=broad-except
            fail_count += 1
            print(f"[BACKFILL][ERROR] insert failed (failures={fail_count}): {exc}")
            try:
                conn.close()
            except Exception:  # pylint: disable=broad-except
                pass
            if RUNNING:
                conn = connect_with_retry(build_db_config())

        if BACKFILL_SLEEP_SECONDS > 0 and RUNNING:
            time.sleep(BACKFILL_SLEEP_SECONDS)

    print(
        f"[BACKFILL] completed inserted={inserted_count} "
        f"requested={total_events} failures={fail_count}"
    )
    return conn


def run():
    register_signal_handlers()
    config = build_db_config()
    conn = connect_with_retry(config)
    if GENERATION_MODE == "backfill":
        conn = run_backfill(conn)
    elif GENERATION_MODE == "backfill_then_stream":
        conn = run_backfill(conn)
        if RUNNING:
            conn = run_stream(conn)
    else:
        conn = run_stream(conn)

    try:
        conn.close()
        print("[SYSTEM] Database connection closed. Shutdown complete.")
    except Exception as exc:  # pylint: disable=broad-except
        print(f"[SYSTEM] Shutdown finished with close warning: {exc}")


if __name__ == "__main__":
    run()
