"""
Dedicated AMQP Raw Audit Archiver Consumer (`worker-audit`).
Berlangganan langsung ke `q_raw_audit_archive` yang diikat pada `etl_topic`
dengan pola multi-word wildcard `raw.#`.
Setiap pesan mentah yang diterbitkan Extract Worker otomatis disalin oleh RabbitMQ
ke antrean ini dan diarsipkan sebagai JSONB di tabel `raw_staging_archive`.
"""
import json
import os
import signal
import sys
import time

from kombu import Connection, Consumer, Exchange, Queue

from src.db import insert_raw_staging

BROKER_URL = os.getenv("CELERY_BROKER_URL", "amqp://guest:guest@rabbitmq:5672//")
_RUNNING = True


def _handle_stop(signum, frame):
    global _RUNNING
    _RUNNING = False


def _infer_source(routing_key: str) -> str:
    rk = (routing_key or "").lower()
    if "usgs" in rk:
        return "USGS"
    if "openmeteo" in rk or "weather" in rk:
        return "Open-Meteo"
    if "gdacs" in rk:
        return "GDACS"
    if "eonet" in rk:
        return "NASA_EONET"
    return "UNKNOWN"


def on_raw_message(body, message):
    routing_key = message.delivery_info.get("routing_key", "raw.unknown")
    source = _infer_source(routing_key)
    try:
        # Format body Celery v2 biasanya berupa list [args, kwargs, embed]
        raw_items = []
        batch_id = "unknown"
        if isinstance(body, (list, tuple)) and len(body) >= 1 and isinstance(body[0], list):
            task_args = body[0]
            if len(task_args) >= 1 and isinstance(task_args[0], list):
                raw_items = task_args[0]
            if len(task_args) >= 2:
                batch_id = str(task_args[1])
        elif isinstance(body, dict):
            raw_items = [body]

        archive_doc = {
            "batch_id": batch_id,
            "routing_key": routing_key,
            "record_count": len(raw_items),
            "sample_records": raw_items[:3],
        }
        insert_raw_staging(source, routing_key, archive_doc)
        message.ack()
    except Exception as exc:
        print(f"[AUDIT ARCHIVER] Gagal menyimpan arsip ({routing_key}): {exc}", flush=True)
        message.reject(requeue=False)


def main():
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    etl_topic = Exchange("etl_topic", type="topic", durable=True)
    etl_dlx = Exchange("etl_dlx", type="direct", durable=True)
    audit_queue = Queue(
        "q_raw_audit_archive",
        exchange=etl_topic,
        routing_key="raw.#",
        durable=True,
    )
    dlq_queue = Queue(
        "q_dead_letter",
        exchange=etl_dlx,
        routing_key="dlq.failed",
        durable=True,
    )

    print("[AUDIT ARCHIVER] Memulai consumer AMQP pada q_raw_audit_archive (binding: raw.#)...", flush=True)
    while _RUNNING:
        try:
            with Connection(BROKER_URL) as conn:
                # Pastikan Dead-Letter Exchange (etl_dlx) & Queue (q_dead_letter) selalu terdeklarasi
                with conn.channel() as ch:
                    dlq_queue.maybe_bind(ch).declare()
                with Consumer(conn, queues=[audit_queue], callbacks=[on_raw_message], accept=["json"]):
                    print("[AUDIT ARCHIVER] Terhubung ke RabbitMQ dan siap mengarsipkan pesan raw.#", flush=True)
                    while _RUNNING:
                        try:
                            conn.drain_events(timeout=2)
                        except TimeoutError:
                            continue
        except Exception as exc:
            print(f"[AUDIT ARCHIVER] Koneksi terputus ({exc}), retry dalam 3 detik...", flush=True)
            time.sleep(3)

    print("[AUDIT ARCHIVER] Dihentikan dengan aman.", flush=True)


if __name__ == "__main__":
    main()
