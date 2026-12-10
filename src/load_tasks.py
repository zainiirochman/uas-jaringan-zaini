"""
Modul Load (Feeder / RDBMS Archiving) — Tahap L pada Pipeline ETL.
Mengonsumsi pesan bersih dari Direct Exchange (`etl_direct`) -> `q_load_rdbms`
dan menyimpannya secara batch UPSERT idempotent ke PostgreSQL 16.
"""
import time
from typing import Dict, List

from src.celery_app import app
from src.db import (
    fetch_events_and_weather,
    upsert_correlated_incidents,
    upsert_disaster_events,
    upsert_weather_daily,
)
from src.entity_matcher import correlate_events_with_weather, match_cross_provider_events
from src.transform_tasks import (
    transform_eonet_records,
    transform_gdacs_records,
    transform_usgs_records,
    transform_weather_records,
)


@app.task(name="src.load_tasks.load_events_batch", bind=True, max_retries=3)
def load_events_batch(self, records: List[Dict], batch_id: str = "events") -> Dict:
    t0 = time.perf_counter()
    count = upsert_disaster_events(records)
    return {
        "stage": "load_events",
        "batch_id": batch_id,
        "upserted": count,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


@app.task(name="src.load_tasks.load_weather_batch", bind=True, max_retries=3)
def load_weather_batch(self, records: List[Dict], batch_id: str = "weather") -> Dict:
    t0 = time.perf_counter()
    count = upsert_weather_daily(records)
    return {
        "stage": "load_weather",
        "batch_id": batch_id,
        "upserted": count,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


@app.task(name="src.load_tasks.load_correlated_batch", bind=True, max_retries=3)
def load_correlated_batch(self, records: List[Dict], batch_id: str = "correlated") -> Dict:
    t0 = time.perf_counter()
    count = upsert_correlated_incidents(records)
    return {
        "stage": "load_correlated",
        "batch_id": batch_id,
        "upserted": count,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


@app.task(name="src.load_tasks.run_entity_matching_and_load")
def run_entity_matching_and_load() -> Dict:
    """
    Menjalankan Cross-Provider Deduplication (USGS <-> GDACS <-> EONET) dan
    Spatial-Temporal Correlation (Bencana <-> Cuaca Haversine <= 150 km, +/-24 jam),
    lalu mengirim hasilnya ke Direct Exchange (`load.rdbms.correlated`).
    """
    t0 = time.perf_counter()
    events, weather = fetch_events_and_weather()
    cross_matches = match_cross_provider_events(events)
    weather_matches = correlate_events_with_weather(events, weather, max_distance_km=150.0)
    all_matches = cross_matches + weather_matches

    upserted = upsert_correlated_incidents(all_matches)
    return {
        "stage": "entity_matching",
        "events_scanned": len(events),
        "weather_scanned": len(weather),
        "cross_provider_matches": len(cross_matches),
        "weather_correlations": len(weather_matches),
        "total_upserted": upserted,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


@app.task(name="src.load_tasks.run_single_queue_etl_chunk", bind=True, max_retries=2)
def run_single_queue_etl_chunk(self, source_type: str, raw_chunk: List[Dict], batch_id: str) -> Dict:
    """
    Task khusus untuk Skenario Benchmark B1 (Single Worker, Single Queue, Concurrency=1):
    menjalankan Transform + NLP + Load dalam 1 antrean tunggal tanpa pemisahan Topic Exchange.
    """
    t0 = time.perf_counter()
    if source_type == "usgs":
        cleaned = transform_usgs_records(raw_chunk)
        upserted = upsert_disaster_events(cleaned)
    elif source_type == "eonet":
        cleaned = transform_eonet_records(raw_chunk)
        upserted = upsert_disaster_events(cleaned)
    elif source_type == "gdacs":
        cleaned = transform_gdacs_records(raw_chunk)
        upserted = upsert_disaster_events(cleaned)
    elif source_type == "openmeteo":
        cleaned = transform_weather_records(raw_chunk)
        upserted = upsert_weather_daily(cleaned)
    else:
        upserted = 0

    return {
        "stage": "single_queue_b1",
        "source_type": source_type,
        "batch_id": batch_id,
        "upserted": upserted,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }
