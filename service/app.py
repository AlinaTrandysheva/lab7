import logging
import os
import threading
import time

import psycopg
from flask import Flask, jsonify

INSTANCE_ID = os.environ["INSTANCE_ID"]
PORT = int(os.environ["PORT"])
DATABASE_URL = os.environ["DATABASE_URL"]
COUNTER_STORAGE = os.environ.get("COUNTER_STORAGE", "db")
JOB_KEY = 7001
JOB_INTERVAL = 10

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s"
)
logging.getLogger("werkzeug").setLevel(logging.WARNING)
log = logging.getLogger(INSTANCE_ID)

app = Flask(__name__)
app.json.ensure_ascii = False
visits = 0
visits_lock = threading.Lock()


def init_db():
    with psycopg.connect(DATABASE_URL) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(1)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS counters ("
            "name TEXT PRIMARY KEY, value BIGINT NOT NULL DEFAULT 0)"
        )
        conn.execute(
            "INSERT INTO counters (name, value) VALUES ('visits', 0) "
            "ON CONFLICT (name) DO NOTHING"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS job_runs ("
            "slot TIMESTAMPTZ NOT NULL UNIQUE, "
            "instance_id TEXT NOT NULL, "
            "started_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )


@app.get("/health")
def health():
    return jsonify(status="ok", instance_id=INSTANCE_ID)


@app.get("/process")
def process():
    return jsonify(instance_id=INSTANCE_ID)


@app.post("/visits")
def add_visit():
    global visits
    if COUNTER_STORAGE == "memory":
        with visits_lock:
            visits += 1
            value = visits
    else:
        with psycopg.connect(DATABASE_URL) as conn:
            value = conn.execute(
                "UPDATE counters SET value = value + 1 "
                "WHERE name = 'visits' RETURNING value"
            ).fetchone()[0]
    return jsonify(visits=value, instance_id=INSTANCE_ID)


@app.get("/visits")
def get_visits():
    if COUNTER_STORAGE == "memory":
        value = visits
    else:
        with psycopg.connect(DATABASE_URL) as conn:
            value = conn.execute(
                "SELECT value FROM counters WHERE name = 'visits'"
            ).fetchone()[0]
    return jsonify(visits=value, instance_id=INSTANCE_ID)


def run_job():
    slot = int(time.time()) // JOB_INTERVAL * JOB_INTERVAL
    slot_text = time.strftime("%H:%M:%S", time.localtime(slot))
    with psycopg.connect(DATABASE_URL) as conn:
        locked = conn.execute(
            "SELECT pg_try_advisory_xact_lock(%s)", (JOB_KEY,)
        ).fetchone()[0]
        if not locked:
            log.info(
                "Интервал %s: блокировка занята, запуск пропущен", slot_text
            )
            return
        done = conn.execute(
            "SELECT instance_id FROM job_runs WHERE slot = to_timestamp(%s)",
            (slot,),
        ).fetchone()
        if done is not None:
            log.info(
                "Интервал %s: задача уже выполнена экземпляром %s",
                slot_text,
                done[0],
            )
            return
        time.sleep(2)
        conn.execute(
            "INSERT INTO job_runs (slot, instance_id) "
            "VALUES (to_timestamp(%s), %s)",
            (slot, INSTANCE_ID),
        )
        log.info("Интервал %s: задача выполнена", slot_text)


def job_loop():
    next_run = time.monotonic()
    while True:
        try:
            run_job()
        except psycopg.Error:
            log.exception("Ошибка при выполнении фоновой задачи")
        next_run += JOB_INTERVAL
        time.sleep(max(0, next_run - time.monotonic()))


if __name__ == "__main__":
    init_db()
    threading.Thread(target=job_loop, daemon=True).start()
    log.info(
        "Экземпляр запущен на порту %s, счётчик хранится: %s",
        PORT,
        COUNTER_STORAGE,
    )
    app.run(host="0.0.0.0", port=PORT, debug=False)
