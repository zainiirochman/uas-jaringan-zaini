"""
Konfigurasi Celery dan Topologi Message Queue AMQP (RabbitMQ)
Menerapkan:
  1. Topic Exchange (`etl_topic`) dengan Binding Wildcard (`*` dan `#`)
  2. Direct Exchange (`etl_direct`) dengan Exact Routing Key
  3. Dead-Letter Exchange (`etl_dlx`) & Dead-Letter Queue (`q_dead_letter`)
  4. Manual Late ACK (`task_acks_late=True`) & Fair Dispatch (`worker_prefetch_multiplier=1`)
  5. Redis Result Backend untuk pelacakan status & metrik latensi
"""
import os
from kombu import Exchange, Queue, binding

# Koneksi Broker RabbitMQ & Result Backend Redis
broker_url = os.getenv("CELERY_BROKER_URL", "amqp://guest:guest@rabbitmq:5672//")
result_backend = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")
broker_connection_retry_on_startup = True

# Definisi AMQP Exchanges
etl_topic = Exchange("etl_topic", type="topic", durable=True)
etl_direct = Exchange("etl_direct", type="direct", durable=True)
etl_dlx = Exchange("etl_dlx", type="direct", durable=True)

# Argumen Dead-Letter Queue untuk semua antrean utama
DLX_ARGS = {
    "x-dead-letter-exchange": "etl_dlx",
    "x-dead-letter-routing-key": "dlq.failed",
}

# Definisi Antrean & Binding AMQP (Sesuai Tabel 2 Proposal)
task_queues = (
    # Antrean Penjadwalan & Extract (Direct)
    Queue(
        "q_extract",
        exchange=etl_direct,
        routing_key="extract.job",
        durable=True,
        queue_arguments=DLX_ARGS,
    ),
    # Topic Binding: Geospasial-Seismik (USGS) & Event Alam (NASA EONET)
    Queue(
        "q_transform_spatial",
        [
            binding(etl_topic, routing_key="raw.seismic.*"),
            binding(etl_topic, routing_key="raw.event.*"),
        ],
        durable=True,
        queue_arguments=DLX_ARGS,
    ),
    # Topic Binding: Deret Waktu Meteorologi (Open-Meteo)
    Queue(
        "q_transform_timeseries",
        exchange=etl_topic,
        routing_key="raw.weather.*",
        durable=True,
        queue_arguments=DLX_ARGS,
    ),
    # Topic Binding: Teks Naratif & Multi-Hazard Alert (GDACS)
    Queue(
        "q_transform_nlp_alert",
        exchange=etl_topic,
        routing_key="raw.alert.#",
        durable=True,
        queue_arguments=DLX_ARGS,
    ),
    # Topic Binding: Raw Audit Archiver (menangkap seluruh pesan mentah raw.#)
    Queue(
        "q_raw_audit_archive",
        exchange=etl_topic,
        routing_key="raw.#",
        durable=True,
    ),
    # Direct Binding: Feeder Load ke PostgreSQL (Exact Match per tabel target)
    Queue(
        "q_load_rdbms",
        [
            binding(etl_direct, routing_key="load.rdbms.events"),
            binding(etl_direct, routing_key="load.rdbms.weather"),
            binding(etl_direct, routing_key="load.rdbms.correlated"),
        ],
        durable=True,
        queue_arguments=DLX_ARGS,
    ),
    # Direct Binding: Antrean khusus Benchmark Skenario B1 (Single Worker, Single Queue)
    Queue(
        "q_benchmark_single",
        exchange=etl_direct,
        routing_key="benchmark.single",
        durable=True,
    ),
    # Dead-Letter Queue (Menampung pesan gagal/corrupt agar zero data loss)
    Queue(
        "q_dead_letter",
        exchange=etl_dlx,
        routing_key="dlq.failed",
        durable=True,
    ),
)

task_default_queue = "q_extract"
task_default_exchange = "etl_direct"
task_default_exchange_type = "direct"
task_default_routing_key = "extract.job"

# Routing otomatis default berdasarkan nama task
task_routes = {
    "src.extract_tasks.*": {
        "exchange": "etl_direct",
        "exchange_type": "direct",
        "routing_key": "extract.job",
    },
    "src.transform_tasks.transform_spatial_batch": {
        "exchange": "etl_topic",
        "exchange_type": "topic",
        "routing_key": "raw.seismic.usgs",
    },
    "src.transform_tasks.transform_eonet_batch": {
        "exchange": "etl_topic",
        "exchange_type": "topic",
        "routing_key": "raw.event.eonet",
    },
    "src.transform_tasks.transform_weather_batch": {
        "exchange": "etl_topic",
        "exchange_type": "topic",
        "routing_key": "raw.weather.openmeteo",
    },
    "src.transform_tasks.transform_gdacs_nlp_batch": {
        "exchange": "etl_topic",
        "exchange_type": "topic",
        "routing_key": "raw.alert.gdacs.multi",
    },
    "src.load_tasks.load_events_batch": {
        "exchange": "etl_direct",
        "exchange_type": "direct",
        "routing_key": "load.rdbms.events",
    },
    "src.load_tasks.load_weather_batch": {
        "exchange": "etl_direct",
        "exchange_type": "direct",
        "routing_key": "load.rdbms.weather",
    },
    "src.load_tasks.load_correlated_batch": {
        "exchange": "etl_direct",
        "exchange_type": "direct",
        "routing_key": "load.rdbms.correlated",
    },
    "src.load_tasks.run_single_queue_etl_chunk": {
        "exchange": "etl_direct",
        "exchange_type": "direct",
        "routing_key": "benchmark.single",
    },
}

# Keandalan & Serialisasi
task_serializer = "json"
result_serializer = "json"
accept_content = ["json"]
timezone = "Asia/Jakarta"
enable_utc = True

task_acks_late = True
task_reject_on_worker_lost = True
worker_prefetch_multiplier = 1
result_expires = 3600
task_track_started = True
