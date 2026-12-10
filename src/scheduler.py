"""
Periodic Scheduler & Traffic Generator (Celery Beat + Burst Mode).
Mensimulasikan pembangkitan data traffic berkala lintas 24 bulan (Jan 2024 - Des 2025).
"""
import os
import sys
import redis

from src.celery_app import app
from src.data_snapshot import get_24_month_windows
from src.extract_tasks import extract_month_window

REDIS_URL = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")
COUNTER_KEY = "etl:periodic:month_cursor"


@app.task(name="src.scheduler.trigger_next_periodic_month")
def trigger_next_periodic_month() -> dict:
    """
    Dipanggil secara periodik oleh Celery Beat.
    Memajukan kursor bulan (0..23 -> Jan 2024 s.d. Des 2025) lalu memicu ekstraksi 4 sumber.
    """
    windows = get_24_month_windows()
    r = redis.from_url(REDIS_URL)
    idx = (int(r.incr(COUNTER_KEY)) - 1) % len(windows)
    start_date, end_date = windows[idx]
    mode = os.getenv("DATA_MODE", "snapshot")

    res = extract_month_window.delay(start_date, end_date, mode)
    print(
        f"[BEAT SCHEDULER] Siklus bulan #{idx + 1}/24 ({start_date} s.d. {end_date}) "
        f"-> dispatched task {res.id}",
        flush=True,
    )
    return {
        "cycle_index": idx + 1,
        "window": f"{start_date}..{end_date}",
        "task_id": res.id,
    }


def trigger_full_2year_burst(mode: str = "snapshot") -> list:
    """Memicu seluruh 24 bulan (2024-2025) secara simultan (Burst Traffic Mode)."""
    windows = get_24_month_windows()
    task_ids = []
    for start_date, end_date in windows:
        res = extract_month_window.delay(start_date, end_date, mode)
        task_ids.append((start_date, end_date, res.id))
    print(f"[BURST] 24 jendela bulanan (2024-2025) telah dikirim ke RabbitMQ ({len(task_ids)} jobs).")
    return task_ids


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--burst":
        trigger_full_2year_burst(os.getenv("DATA_MODE", "snapshot"))
    else:
        trigger_next_periodic_month()
