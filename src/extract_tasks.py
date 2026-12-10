"""
Modul Extract (Reader / Parser Multiformat) — Tahap E pada Pipeline ETL.
Mengambil data dari 4 penyedia multimodal (USGS GeoJSON, Open-Meteo CSV,
GDACS GeoJSON+HTML, NASA EONET JSON), memecahnya ke dalam chunk optimal,
dan menerbitkannya ke RabbitMQ Topic Exchange (`etl_topic`) sesuai routing key.
"""
import os
import time
from typing import Dict, List

from src.celery_app import app
from src.data_snapshot import (
    load_eonet_window,
    load_gdacs_window,
    load_openmeteo_window,
    load_usgs_window,
)


def _chunk_list(items: List, size: int) -> List[List]:
    return [items[i : i + size] for i in range(0, len(items), size)]


@app.task(name="src.extract_tasks.extract_usgs_seismic", bind=True, max_retries=3)
def extract_usgs_seismic(
    self, start_date: str, end_date: str, mode: str = None, chunk_size: int = 80
) -> Dict:
    mode = mode or os.getenv("DATA_MODE", "snapshot")
    t0 = time.perf_counter()
    features = load_usgs_window(start_date, end_date, mode=mode)
    chunks = _chunk_list(features, chunk_size)

    dispatched = []
    for idx, chunk in enumerate(chunks):
        res = app.send_task(
            "src.transform_tasks.transform_spatial_batch",
            args=[chunk, f"usgs_{start_date}_{idx}"],
            exchange="etl_topic",
            exchange_type="topic",
            routing_key="raw.seismic.usgs",
        )
        dispatched.append(res.id)

    return {
        "source": "USGS",
        "window": f"{start_date}..{end_date}",
        "records": len(features),
        "chunks": len(chunks),
        "task_ids": dispatched,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


@app.task(name="src.extract_tasks.extract_eonet_events", bind=True, max_retries=3)
def extract_eonet_events(
    self, start_date: str, end_date: str, mode: str = None, chunk_size: int = 40
) -> Dict:
    mode = mode or os.getenv("DATA_MODE", "snapshot")
    t0 = time.perf_counter()
    events = load_eonet_window(start_date, end_date, mode=mode)
    chunks = _chunk_list(events, chunk_size)

    dispatched = []
    for idx, chunk in enumerate(chunks):
        res = app.send_task(
            "src.transform_tasks.transform_eonet_batch",
            args=[chunk, f"eonet_{start_date}_{idx}"],
            exchange="etl_topic",
            exchange_type="topic",
            routing_key="raw.event.eonet",
        )
        dispatched.append(res.id)

    return {
        "source": "NASA_EONET",
        "window": f"{start_date}..{end_date}",
        "records": len(events),
        "chunks": len(chunks),
        "task_ids": dispatched,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


@app.task(name="src.extract_tasks.extract_openmeteo_weather", bind=True, max_retries=3)
def extract_openmeteo_weather(
    self, start_date: str, end_date: str, mode: str = None, chunk_size: int = 150
) -> Dict:
    mode = mode or os.getenv("DATA_MODE", "snapshot")
    t0 = time.perf_counter()
    rows = load_openmeteo_window(start_date, end_date, mode=mode)
    chunks = _chunk_list(rows, chunk_size)

    dispatched = []
    for idx, chunk in enumerate(chunks):
        res = app.send_task(
            "src.transform_tasks.transform_weather_batch",
            args=[chunk, f"openmeteo_{start_date}_{idx}"],
            exchange="etl_topic",
            exchange_type="topic",
            routing_key="raw.weather.openmeteo",
        )
        dispatched.append(res.id)

    return {
        "source": "Open-Meteo",
        "window": f"{start_date}..{end_date}",
        "records": len(rows),
        "chunks": len(chunks),
        "task_ids": dispatched,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


@app.task(name="src.extract_tasks.extract_gdacs_alerts", bind=True, max_retries=3)
def extract_gdacs_alerts(
    self, start_date: str, end_date: str, mode: str = None, chunk_size: int = 40
) -> Dict:
    mode = mode or os.getenv("DATA_MODE", "snapshot")
    t0 = time.perf_counter()
    features = load_gdacs_window(start_date, end_date, mode=mode)

    # Kelompokkan berdasarkan tipe bencana untuk membuktikan multi-level wildcard `raw.alert.#`
    by_type: Dict[str, List[Dict]] = {}
    for feat in features:
        etype = (feat.get("properties", {}).get("eventtype") or "other").lower()
        by_type.setdefault(etype, []).append(feat)

    dispatched = []
    total_chunks = 0
    for etype, items in by_type.items():
        for idx, chunk in enumerate(_chunk_list(items, chunk_size)):
            res = app.send_task(
                "src.transform_tasks.transform_gdacs_nlp_batch",
                args=[chunk, f"gdacs_{etype}_{start_date}_{idx}"],
                exchange="etl_topic",
                exchange_type="topic",
                routing_key=f"raw.alert.gdacs.{etype}",
            )
            dispatched.append(res.id)
            total_chunks += 1

    return {
        "source": "GDACS",
        "window": f"{start_date}..{end_date}",
        "records": len(features),
        "chunks": total_chunks,
        "event_types": list(by_type.keys()),
        "task_ids": dispatched,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


@app.task(name="src.extract_tasks.extract_month_window")
def extract_month_window(start_date: str, end_date: str, mode: str = None) -> Dict:
    """Memicu ekstraksi paralel ke-4 penyedia data untuk 1 jendela waktu."""
    mode = mode or os.getenv("DATA_MODE", "snapshot")
    t_usgs = extract_usgs_seismic.delay(start_date, end_date, mode)
    t_meteo = extract_openmeteo_weather.delay(start_date, end_date, mode)
    t_gdacs = extract_gdacs_alerts.delay(start_date, end_date, mode)
    t_eonet = extract_eonet_events.delay(start_date, end_date, mode)
    return {
        "window": f"{start_date}..{end_date}",
        "mode": mode,
        "dispatched": {
            "usgs": t_usgs.id,
            "openmeteo": t_meteo.id,
            "gdacs": t_gdacs.id,
            "eonet": t_eonet.id,
        },
    }
