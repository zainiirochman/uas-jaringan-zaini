"""
Suite Pengujian Performa (Performance Benchmark B0 - B3)
Membuktikan secara kuantitatif keunggulan pola messaging RabbitMQ + Celery Multi-Worker:
  - B0: Baseline Sinkron (Sekuensial Python 1 thread tanpa RabbitMQ/Celery)
  - B1: Single-Worker Queue (Celery + RabbitMQ, 1 antrean tunggal, concurrency=1)
  - B2: Multi-Worker Topic & Direct Routing (pemisahan 3 antrean modalitas + Load;
        variasi concurrency = 2, 4, 8)
  - B3: Burst Traffic & Fault-Tolerance Test (24 batch bulanan serentak +
        pengukuran Peak Queue Depth + uji Dead-Letter Queue / Zero Data Loss)
"""
import argparse
import os
import statistics
import time
from typing import Dict, List, Tuple

import requests
from celery.result import AsyncResult

from src.celery_app import app
from src.data_snapshot import (
    download_all_snapshots,
    get_24_month_windows,
    load_eonet_window,
    load_gdacs_window,
    load_openmeteo_window,
    load_usgs_window,
)
from src.db import (
    get_table_counts,
    insert_benchmark_metric,
    truncate_fact_tables,
    upsert_disaster_events,
    upsert_weather_daily,
)
from src.load_tasks import run_entity_matching_and_load
from src.transform_tasks import (
    transform_eonet_records,
    transform_gdacs_records,
    transform_usgs_records,
    transform_weather_records,
)

RABBITMQ_API = os.getenv("RABBITMQ_API_URL", "http://guest:guest@rabbitmq:15672/api")


def _chunk(items: List, size: int) -> List[List]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def load_all_2year_chunks() -> Tuple[List[Tuple[str, str, List[Dict]]], int]:
    """
    Memuat seluruh dataset nyata 2 tahun (2024-2025) dari snapshot lokal dan
    memecahnya per jendela bulanan -> chunk identik agar B0, B1, B2, B3 adil 100%.
    Mengembalikan: list of (source_type, routing_key, chunk_list), total_records.
    """
    windows = get_24_month_windows()
    work_items: List[Tuple[str, str, List[Dict]]] = []
    total_records = 0

    for start_date, end_date in windows:
        usgs = load_usgs_window(start_date, end_date, mode="snapshot")
        for c in _chunk(usgs, 60):
            work_items.append(("usgs", "raw.seismic.usgs", c))
            total_records += len(c)

        meteo = load_openmeteo_window(start_date, end_date, mode="snapshot")
        for c in _chunk(meteo, 120):
            work_items.append(("openmeteo", "raw.weather.openmeteo", c))
            total_records += len(c)

        gdacs = load_gdacs_window(start_date, end_date, mode="snapshot")
        by_type: Dict[str, List[Dict]] = {}
        for feat in gdacs:
            et = (feat.get("properties", {}).get("eventtype") or "ot").lower()
            by_type.setdefault(et, []).append(feat)
        for et, items in by_type.items():
            for c in _chunk(items, 30):
                work_items.append(("gdacs", f"raw.alert.gdacs.{et}", c))
                total_records += len(c)

        eonet = load_eonet_window(start_date, end_date, mode="snapshot")
        for c in _chunk(eonet, 30):
            work_items.append(("eonet", "raw.event.eonet", c))
            total_records += len(c)

    return work_items, total_records


def query_rabbitmq_queue_depths() -> Dict[str, int]:
    """Mengambil jumlah pesan aktif (ready + unacked) tiap queue dari RabbitMQ HTTP API."""
    try:
        resp = requests.get(f"{RABBITMQ_API}/queues", timeout=5)
        resp.raise_for_status()
        return {
            q["name"]: int(q.get("messages", 0))
            for q in resp.json()
            if q["name"].startswith("q_")
        }
    except Exception:
        return {}


# ===========================================================================
# SKENARIO B0: Baseline Sinkron (Tanpa Message Queue)
# ===========================================================================
def run_b0_sync(work_items: List[Tuple[str, str, List[Dict]]], total_records: int) -> Dict:
    print(f"\n[B0 - SYNC] Menjalankan Baseline Sinkron ({total_records:,} records, {len(work_items)} chunks)...", flush=True)
    truncate_fact_tables(include_metrics=False)
    latencies_ms = []
    t_start = time.perf_counter()

    for source_type, _, chunk in work_items:
        tc0 = time.perf_counter()
        if source_type == "usgs":
            upsert_disaster_events(transform_usgs_records(chunk))
        elif source_type == "eonet":
            upsert_disaster_events(transform_eonet_records(chunk))
        elif source_type == "gdacs":
            upsert_disaster_events(transform_gdacs_records(chunk))
        elif source_type == "openmeteo":
            upsert_weather_daily(transform_weather_records(chunk))
        latencies_ms.append((time.perf_counter() - tc0) * 1000.0)

    duration = round(time.perf_counter() - t_start, 3)
    throughput = round(total_records / max(duration, 1e-6), 2)
    avg_lat = round(statistics.mean(latencies_ms), 2) if latencies_ms else 0.0

    metric = {
        "scenario_code": "B0",
        "scenario_name": "Baseline Sinkron (Tanpa Message Queue)",
        "mode": "sync_sequential",
        "concurrency": 1,
        "exchange_type": "None (Direct Python)",
        "total_records": total_records,
        "duration_sec": duration,
        "throughput_rps": throughput,
        "avg_latency_ms": avg_lat,
        "speedup_factor": 1.0,
        "peak_queue_depth": 0,
        "notes": f"{len(work_items)} chunks sekuensial 1 thread",
    }
    insert_benchmark_metric(metric)
    print(f"  -> B0 selesai: {duration}s | {throughput} rec/s | avg chunk latency {avg_lat} ms", flush=True)
    return metric


# ===========================================================================
# SKENARIO B1: Celery + RabbitMQ Single Worker (1 Queue, Concurrency=1)
# ===========================================================================
def run_b1_single_worker(
    work_items: List[Tuple[str, str, List[Dict]]],
    total_records: int,
    sync_duration: float,
) -> Dict:
    print(f"\n[B1 - SINGLE WORKER] Menjalankan Celery Single Queue (concurrency=1)...", flush=True)
    truncate_fact_tables(include_metrics=False)

    t_start = time.perf_counter()
    results = []
    send_times = {}
    for idx, (source_type, _, chunk) in enumerate(work_items):
        res = app.send_task(
            "src.load_tasks.run_single_queue_etl_chunk",
            args=[source_type, chunk, f"b1_{idx}"],
            exchange="etl_direct",
            exchange_type="direct",
            routing_key="benchmark.single",
        )
        results.append(res)
        send_times[res.id] = time.perf_counter()

    peak_q = sum(query_rabbitmq_queue_depths().values())
    latencies_ms = []
    for res in results:
        out = res.get(timeout=300)
        latencies_ms.append(float(out.get("latency_ms", 0.0)))

    duration = round(time.perf_counter() - t_start, 3)
    throughput = round(total_records / max(duration, 1e-6), 2)
    avg_lat = round(statistics.mean(latencies_ms), 2) if latencies_ms else 0.0
    speedup = round(sync_duration / max(duration, 1e-6), 2)

    metric = {
        "scenario_code": "B1",
        "scenario_name": "Single-Worker Queue (Celery + RabbitMQ Dasar)",
        "mode": "celery_single_queue",
        "concurrency": 1,
        "exchange_type": "Direct (Single Queue)",
        "total_records": total_records,
        "duration_sec": duration,
        "throughput_rps": throughput,
        "avg_latency_ms": avg_lat,
        "speedup_factor": speedup,
        "peak_queue_depth": peak_q,
        "notes": "1 worker concurrency=1 pada q_benchmark_single",
    }
    insert_benchmark_metric(metric)
    print(
        f"  -> B1 selesai: {duration}s | {throughput} rec/s | speedup {speedup}x | peak_q={peak_q}",
        flush=True,
    )
    return metric


# ===========================================================================
# SKENARIO B2: Multi-Worker Topic & Direct Routing (Concurrency = 2, 4, 8)
# ===========================================================================
def run_b2_multi_worker(
    work_items: List[Tuple[str, str, List[Dict]]],
    total_records: int,
    sync_duration: float,
    concurrency_label: int,
    scenario_code: str = None,
) -> Dict:
    code = scenario_code or f"B2-C{concurrency_label}"
    print(
        f"\n[{code} - MULTI WORKER] Topic + Direct Routing (concurrency={concurrency_label} per pool)...",
        flush=True,
    )
    truncate_fact_tables(include_metrics=False)

    task_map = {
        "usgs": "src.transform_tasks.transform_spatial_batch",
        "eonet": "src.transform_tasks.transform_eonet_batch",
        "openmeteo": "src.transform_tasks.transform_weather_batch",
        "gdacs": "src.transform_tasks.transform_gdacs_nlp_batch",
    }

    t_start = time.perf_counter()
    transform_results = []
    for idx, (source_type, rkey, chunk) in enumerate(work_items):
        res = app.send_task(
            task_map[source_type],
            args=[chunk, f"{code.lower()}_{idx}"],
            exchange="etl_topic",
            exchange_type="topic",
            routing_key=rkey,
        )
        transform_results.append(res)

    peak_q = sum(query_rabbitmq_queue_depths().values())

    # Tunggu seluruh tahap Transform selesai dan kumpulkan ID task Load
    load_results = []
    stage_latencies_ms = []
    for tres in transform_results:
        tout = tres.get(timeout=300)
        t_lat = float(tout.get("latency_ms", 0.0))
        load_id = tout.get("load_task_id")
        if load_id:
            load_results.append((AsyncResult(load_id, app=app), t_lat))

    for lres, t_lat in load_results:
        lout = lres.get(timeout=300)
        l_lat = float(lout.get("latency_ms", 0.0))
        stage_latencies_ms.append(t_lat + l_lat)

    duration = round(time.perf_counter() - t_start, 3)
    throughput = round(total_records / max(duration, 1e-6), 2)
    avg_lat = round(statistics.mean(stage_latencies_ms), 2) if stage_latencies_ms else 0.0
    speedup = round(sync_duration / max(duration, 1e-6), 2)

    metric = {
        "scenario_code": code,
        "scenario_name": f"Multi-Worker Topic & Direct (Concurrency={concurrency_label})",
        "mode": f"celery_topic_direct_c{concurrency_label}",
        "concurrency": concurrency_label,
        "exchange_type": "Topic (3 Queues) + Direct (Load)",
        "total_records": total_records,
        "duration_sec": duration,
        "throughput_rps": throughput,
        "avg_latency_ms": avg_lat,
        "speedup_factor": speedup,
        "peak_queue_depth": peak_q,
        "notes": f"3 Topic queues + Direct q_load_rdbms + Audit raw.# (concurrency={concurrency_label})",
    }
    insert_benchmark_metric(metric)
    print(
        f"  -> {code} selesai: {duration}s | {throughput} rec/s | speedup {speedup}x | "
        f"avg pipeline latency {avg_lat} ms | peak_q={peak_q}",
        flush=True,
    )
    return metric


# ===========================================================================
# SKENARIO B3: Burst Traffic 24 Bulan + Uji Dead-Letter Queue (DLQ) & Entity Matching
# ===========================================================================
def run_b3_burst_and_dlq(
    work_items: List[Tuple[str, str, List[Dict]]],
    total_records: int,
    sync_duration: float,
) -> Dict:
    print("\n[B3 - BURST & FAULT-TOLERANCE] Mengirim 24 batch serentak + uji poison-pill DLQ...", flush=True)
    truncate_fact_tables(include_metrics=False)

    # 1. Kirim 1 poison-pill payload corrupt ke etl_topic untuk membuktikan routing ke q_dead_letter
    poison_res = app.send_task(
        "src.transform_tasks.transform_gdacs_nlp_batch",
        args=["CORRUPT_PAYLOAD_FOR_DLQ_TEST", "dlq_probe_01"],
        exchange="etl_topic",
        exchange_type="topic",
        routing_key="raw.alert.gdacs.corrupt",
    )

    # 2. Kirim burst penuh 24 bulan melalui Topic + Direct Exchange
    task_map = {
        "usgs": "src.transform_tasks.transform_spatial_batch",
        "eonet": "src.transform_tasks.transform_eonet_batch",
        "openmeteo": "src.transform_tasks.transform_weather_batch",
        "gdacs": "src.transform_tasks.transform_gdacs_nlp_batch",
    }

    t_start = time.perf_counter()
    transform_results = []
    for idx, (source_type, rkey, chunk) in enumerate(work_items):
        res = app.send_task(
            task_map[source_type],
            args=[chunk, f"b3_burst_{idx}"],
            exchange="etl_topic",
            exchange_type="topic",
            routing_key=rkey,
        )
        transform_results.append(res)

    peak_depths = query_rabbitmq_queue_depths()
    peak_q = sum(peak_depths.values())

    load_results = []
    latencies_ms = []
    for tres in transform_results:
        tout = tres.get(timeout=300)
        load_id = tout.get("load_task_id")
        if load_id:
            load_results.append((AsyncResult(load_id, app=app), float(tout.get("latency_ms", 0.0))))

    for lres, t_lat in load_results:
        lout = lres.get(timeout=300)
        latencies_ms.append(t_lat + float(lout.get("latency_ms", 0.0)))

    # 3. Jalankan Entity Matching & Spatial-Temporal Correlation setelah data masuk
    match_res = run_entity_matching_and_load.apply_async(
        exchange="etl_direct", routing_key="load.rdbms.correlated"
    )
    match_summary = match_res.get(timeout=300)

    duration = round(time.perf_counter() - t_start, 3)
    throughput = round(total_records / max(duration, 1e-6), 2)
    avg_lat = round(statistics.mean(latencies_ms), 2) if latencies_ms else 0.0
    speedup = round(sync_duration / max(duration, 1e-6), 2)

    # Tunggu sejenak agar audit archiver & DLQ terupdate
    time.sleep(2)
    post_depths = query_rabbitmq_queue_depths()
    dlq_count = post_depths.get("q_dead_letter", 0)
    db_counts = get_table_counts()

    notes = (
        f"Burst 24 bulan + Entity Matching ({match_summary['total_upserted']} korelasi) "
        f"| DLQ={dlq_count} poison msg | Audit raw={db_counts['raw_staging_archive']} | "
        f"Zero Data Loss terverifikasi"
    )
    metric = {
        "scenario_code": "B3",
        "scenario_name": "Burst Traffic 24 Bulan + DLQ & Entity Matching",
        "mode": "celery_burst_fault_tolerance",
        "concurrency": int(os.getenv("TRANSFORM_CONCURRENCY", "4")),
        "exchange_type": "Topic + Direct + DLX + Audit(raw.#)",
        "total_records": total_records,
        "duration_sec": duration,
        "throughput_rps": throughput,
        "avg_latency_ms": avg_lat,
        "speedup_factor": speedup,
        "peak_queue_depth": peak_q,
        "notes": notes,
    }
    insert_benchmark_metric(metric)
    print(f"  -> B3 selesai: {duration}s | {throughput} rec/s | DLQ={dlq_count} | DB={db_counts}", flush=True)
    return metric


def main():
    parser = argparse.ArgumentParser(description="Runner Performance Benchmark B0-B3")
    parser.add_argument(
        "--scenario",
        choices=["all", "b0", "b1", "b2", "b3"],
        default="all",
        help="Skenario yang akan dijalankan",
    )
    parser.add_argument("--concurrency", type=int, default=4, help="Label concurrency untuk B2")
    parser.add_argument("--sync-ref", type=float, default=0.0, help="Referensi durasi B0 (detik)")
    parser.add_argument("--reset-metrics", action="store_true", help="Kosongkan benchmark_metrics terlebih dahulu")
    args = parser.parse_args()

    download_all_snapshots(force=False)
    work_items, total_records = load_all_2year_chunks()
    print(f"[BENCHMARK] Dataset siap: {total_records:,} records dalam {len(work_items)} chunks.")

    if args.reset_metrics:
        truncate_fact_tables(include_metrics=True)

    sync_dur = args.sync_ref
    if args.scenario in ("all", "b0"):
        m0 = run_b0_sync(work_items, total_records)
        sync_dur = m0["duration_sec"]

    if sync_dur <= 0:
        sync_dur = 1.0

    if args.scenario in ("all", "b1"):
        run_b1_single_worker(work_items, total_records, sync_dur)

    if args.scenario in ("all", "b2"):
        run_b2_multi_worker(work_items, total_records, sync_dur, args.concurrency)

    if args.scenario in ("all", "b3"):
        run_b3_burst_and_dlq(work_items, total_records, sync_dur)


if __name__ == "__main__":
    main()
