"""
Instansiasi aplikasi Celery terpusat beserta konfigurasi Celery Beat (Periodic Scheduler).
"""
import os
from celery import Celery

app = Celery(
    "uas_disaster_aggregator",
    include=[
        "src.extract_tasks",
        "src.transform_tasks",
        "src.load_tasks",
        "src.scheduler",
    ],
)

app.config_from_object("config.celery_config")

# Jadwal Periodik Celery Beat (Historical Periodic Replay per jendela bulan)
BEAT_INTERVAL = float(os.getenv("BEAT_INTERVAL_SECONDS", "15"))

app.conf.beat_schedule = {
    "periodic-multimodal-disaster-extract": {
        "task": "src.scheduler.trigger_next_periodic_month",
        "schedule": BEAT_INTERVAL,
        "options": {
            "exchange": "etl_direct",
            "routing_key": "extract.job",
        },
    }
}
