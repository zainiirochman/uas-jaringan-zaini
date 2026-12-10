import json
import os

OUT_DIR = "/var/www/html/jaringan-cloud/uas-kbj-disaster-aggregator/notebooks"
os.makedirs(OUT_DIR, exist_ok=True)


def md_cell(source: str) -> dict:
    return {
        "cell_type": "markdown",
        "metadata": {},
        "source": [line + "\n" for line in source.strip().splitlines()],
    }


def code_cell(source: str) -> dict:
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": [line + "\n" for line in source.strip().splitlines()],
    }


def save_nb(filename: str, cells: list):
    nb = {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {
                "name": "python",
                "version": "3.12",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    path = os.path.join(OUT_DIR, filename)
    with open(path, "w", encoding="utf-8") as fp:
        json.dump(nb, fp, indent=2, ensure_ascii=False)
    print(f"[OK] Created notebook: {path}")


def build_nb1():
    cells = [
        md_cell("""# 01. Demonstrasi End-to-End Pipeline ETL Multimodal (Kebencanaan & Cuaca Indonesia 2024–2025)

**Mata Kuliah:** Komputasi Berbasis Jaringan — Prodi S2 Informatika, Universitas Negeri Surabaya  
**Tim Kelompok (3 Orang):**
1. **Muhammad Zaini Rochman** (`26051905037`) — Infrastruktur Docker, Message Broker & Extract
2. **Hendra Cahyo Setiawan** (`26051905039`) — Transform, NLP Sederhana & Entity Matching
3. **Hefri Maulana Rizka** (`26051905015`) — Feeder RDBMS, Performance Benchmark & Integrasi

Notebook ini mendemonstrasikan alur lengkap sistem **Aggregator Data Kebencanaan & Cuaca Multimodal** menggunakan **Celery**, **RabbitMQ (Topic, Direct, DLX)**, **Redis Result Backend**, dan **PostgreSQL 16**."""),

        code_cell("""import os
import sys
import json
import time
import warnings
import requests
import pandas as pd
import matplotlib.pyplot as plt
from collections import Counter

warnings.filterwarnings("ignore", category=UserWarning)

if "/app" not in sys.path:
    sys.path.insert(0, "/app")

from src.db import get_conn, get_table_counts
from src.data_snapshot import download_all_snapshots, load_usgs_window, load_openmeteo_window, load_gdacs_window, load_eonet_window
from src.celery_app import app

RABBITMQ_API = os.getenv("RABBITMQ_API_URL", "http://guest:guest@rabbitmq:15672/api")
print("Environment siap! Broker:", app.conf.broker_url)
print("Result Backend:", app.conf.result_backend)"""),

        md_cell("""## 1. Inspeksi Topologi Message Queue RabbitMQ (Exchanges, Queues, dan Bindings)
Membuktikan secara langsung konfigurasi kanal AMQP sesuai Tabel 2 Proposal (`etl_topic`, `etl_direct`, `etl_dlx`, wildcard `*` dan `#`, serta Dead-Letter Queue `q_dead_letter`)."""),

        code_cell("""exchanges = requests.get(f"{RABBITMQ_API}/exchanges", timeout=5).json()
etl_ex = [
    {"exchange": e["name"], "type": e["type"], "durable": e["durable"]}
    for e in exchanges if e["name"].startswith("etl_")
]
print("=== DAFTAR AMQP EXCHANGES ===")
display(pd.DataFrame(etl_ex))

bindings = requests.get(f"{RABBITMQ_API}/bindings", timeout=5).json()
etl_bind = [
    {
        "exchange": b["source"],
        "queue_tujuan": b["destination"],
        "routing_key / binding": b["routing_key"],
    }
    for b in bindings if b["source"].startswith("etl_")
]
print("\\n=== DAFTAR BINDING & ROUTING KEY ===")
display(pd.DataFrame(etl_bind).sort_values(["exchange", "queue_tujuan"]).reset_index(drop=True))"""),

        md_cell("""## 2. Verifikasi Dataset Multimodal 2 Tahun (1 Jan 2024 – 31 Des 2025)
Menunjukkan tiga modalitas data berbeda dari 4 layanan API terbuka:
1. **Geospasial-Seismik 3D (`GeoJSON`):** USGS Earthquake Catalog (Indonesia, $M \\ge 4.0$)
2. **Deret Waktu Numerik (`CSV Time-Series`):** Open-Meteo Historical Archive ERA5 (10 Kota Rawan Bencana Indonesia)
3. **Teks Naratif & Alert Multi-Bencana (`GeoJSON + HTML` & `JSON`):** GDACS Multi-Hazard API + NASA EONET v3"""),

        code_cell("""summary = download_all_snapshots(force=False)
df_sources = pd.DataFrame([
    {"Sumber Data": "USGS Earthquake (FDSNWS)", "Modalitas": "Geospasial-Seismik 3D", "Format": "GeoJSON", "Jumlah Record (2024-2025)": summary["usgs"]},
    {"Sumber Data": "Open-Meteo Archive (10 Kota)", "Modalitas": "Deret Waktu Numerik", "Format": "CSV Time-Series", "Jumlah Record (2024-2025)": summary["openmeteo"]},
    {"Sumber Data": "GDACS Multi-Hazard Alert", "Modalitas": "Teks Naratif & Alert", "Format": "GeoJSON + HTML", "Jumlah Record (2024-2025)": summary["gdacs"]},
    {"Sumber Data": "NASA EONET v3 Tracker", "Modalitas": "Metadata Peristiwa Alam", "Format": "JSON", "Jumlah Record (2024-2025)": summary["eonet"]},
])
print(f"Total rekaman multimodal (2 tahun): {sum(summary.values()):,} records")
display(df_sources)

# Sampel mentah masing-masing modalitas (Januari 2024)
s_usgs = load_usgs_window("2024-01-01", "2024-01-31", mode="snapshot")[:1]
s_meteo = load_openmeteo_window("2024-01-01", "2024-01-03", mode="snapshot")[:2]
s_gdacs = load_gdacs_window("2024-01-01", "2024-03-31", mode="snapshot")[:1]
s_eonet = load_eonet_window("2024-01-01", "2025-12-31", mode="snapshot")[:2]

print("\\n[Sampel Modalitas 1 - USGS GeoJSON]:", json.dumps(s_usgs[0]["properties"].get("title"), ensure_ascii=False), "| coords:", s_usgs[0]["geometry"]["coordinates"])
print("[Sampel Modalitas 2 - Open-Meteo CSV]:", s_meteo[0])
if s_gdacs:
    gp = s_gdacs[0]["properties"]
    print("[Sampel Modalitas 3 - GDACS HTML]:", gp.get("eventtype"), "|", gp.get("alertlevel"), "|", gp.get("htmldescription"))
if s_eonet:
    print("[Sampel Modalitas 3 - NASA EONET]:", s_eonet[0].get("id"), "|", s_eonet[0].get("title"))"""),

        md_cell("""## 3. Uji Coba Live Pipeline ETL Asinkron (Extract → Topic Exchange → Transform/NLP → Direct Exchange → Load RDBMS)
Kita memicu 1 jendela bulanan (`2024-01-01` s.d. `2024-01-31`) melalui `extract_month_window` dan memverifikasi hasil penyimpanan pada seluruh 6 tabel PostgreSQL (termasuk *raw audit archive* dari binding `raw.#`)."""),

        code_cell("""from src.extract_tasks import extract_usgs_seismic, extract_openmeteo_weather, extract_gdacs_alerts, extract_eonet_events
from celery.result import AsyncResult

t0 = time.perf_counter()
r_usgs = extract_usgs_seismic.delay("2024-01-01", "2024-01-31", "snapshot")
r_meteo = extract_openmeteo_weather.delay("2024-01-01", "2024-01-31", "snapshot")
r_gdacs = extract_gdacs_alerts.delay("2024-01-01", "2024-01-31", "snapshot")
r_eonet = extract_eonet_events.delay("2024-01-01", "2024-01-31", "snapshot")

extract_outputs = [r.get(timeout=60) for r in (r_usgs, r_meteo, r_gdacs, r_eonet)]
# Tunggu seluruh transform + load downstream selesai
for out in extract_outputs:
    for tid in out.get("task_ids", []):
        tout = AsyncResult(tid, app=app).get(timeout=60)
        if tout.get("load_task_id"):
            AsyncResult(tout["load_task_id"], app=app).get(timeout=60)

elapsed = round(time.perf_counter() - t0, 3)
print(f"Pipeline 1 bulan (Jan 2024) selesai end-to-end dalam {elapsed} detik!")
display(pd.DataFrame([
    {"Sumber": o["source"], "Records": o["records"], "Chunks -> RabbitMQ": o["chunks"], "Extract (s)": o["elapsed_sec"]}
    for o in extract_outputs
]))"""),

        md_cell("""## 4. Validasi Pengarsipan RDBMS PostgreSQL (6 Tabel Data Warehouse & Archive)
Menampilkan jumlah rekaman pada keenam tabel PostgreSQL hasil agregasi penuh periode 2 tahun (2024–2025)."""),

        code_cell("""counts = get_table_counts()
df_counts = pd.DataFrame([{"Tabel PostgreSQL": k, "Jumlah Baris": v} for k, v in counts.items()])
display(df_counts)

with get_conn() as conn:
    df_by_src = pd.read_sql(
        \"\"\"
        SELECT source, hazard_type, COUNT(*) AS jumlah_kejadian,
               ROUND(AVG(severity_score)::numeric, 2) AS avg_severity,
               ROUND(MAX(magnitude)::numeric, 2) AS max_magnitude
        FROM fact_disaster_events
        GROUP BY source, hazard_type
        ORDER BY jumlah_kejadian DESC
        \"\"\",
        conn,
    )
print("\\n=== REKAPITULASI KEJADIAN BENCANA PER SUMBER & JENIS (2024-2025) ===")
display(df_by_src)"""),

        md_cell("""## 5. Hasil Pipeline NLP Sederhana (HTML Cleaning, Gazetteer NER, TF-IDF Keywords, & Klasifikasi Urgensi)"""),

        code_cell("""with get_conn() as conn:
    df_nlp_sample = pd.read_sql(
        \"\"\"
        SELECT source, hazard_type, alert_level, extracted_region,
               LEFT(raw_text, 65) AS raw_text_snippet,
               nlp_keywords, severity_score, severity_label
        FROM fact_disaster_events
        WHERE source IN ('GDACS', 'NASA_EONET', 'USGS')
        ORDER BY severity_score DESC
        LIMIT 12
        \"\"\",
        conn,
    )
    df_regions = pd.read_sql(
        \"\"\"
        SELECT extracted_region, COUNT(*) AS total
        FROM fact_disaster_events
        WHERE extracted_region <> 'Indonesia (Umum)'
        GROUP BY extracted_region
        ORDER BY total DESC
        LIMIT 12
        \"\"\",
        conn,
    )
    df_kw_rows = pd.read_sql("SELECT nlp_keywords FROM fact_disaster_events WHERE array_length(nlp_keywords, 1) > 0", conn)
    df_sev = pd.read_sql(
        "SELECT severity_label, COUNT(*) AS total FROM fact_disaster_events GROUP BY severity_label ORDER BY total DESC",
        conn,
    )

print("=== SAMPEL KELUARAN NLP & SEVERITY SCORING ===")
display(df_nlp_sample)

kw_counter = Counter()
for kws in df_kw_rows["nlp_keywords"]:
    if kws:
        kw_counter.update(kws)
top_kw = pd.DataFrame(kw_counter.most_common(15), columns=["Keyword (TF-IDF)", "Frekuensi"])

fig, axes = plt.subplots(1, 2, figsize=(13, 4.8), dpi=130)
axes[0].barh(df_regions["extracted_region"][::-1], df_regions["total"][::-1], color="#1d4ed8")
axes[0].set_title("Top 12 Wilayah Teridentifikasi Gazetteer NER (2024–2025)", fontsize=10.5, fontweight="bold")
axes[0].set_xlabel("Jumlah Kejadian")
axes[0].grid(axis="x", linestyle="--", alpha=0.4)

axes[1].barh(top_kw["Keyword (TF-IDF)"][::-1], top_kw["Frekuensi"][::-1], color="#15803d")
axes[1].set_title("Top 15 Kata Kunci Dominan (TF-IDF Extraction)", fontsize=10.5, fontweight="bold")
axes[1].set_xlabel("Kemunculan dalam Top-5 TF-IDF")
axes[1].grid(axis="x", linestyle="--", alpha=0.4)

plt.tight_layout()
plt.savefig("/app/notebooks/output/nlp_ner_tfidf_summary.png", dpi=150, bbox_inches="tight")
plt.show()"""),

        md_cell("""## 6. Hasil Entity Matching Lintas Penyedia & Korelasi Spasial-Temporal Bencana–Cuaca Ekstrem"""),

        code_cell("""with get_conn() as conn:
    df_match_summary = pd.read_sql(
        \"\"\"
        SELECT match_type, matched_sources, COUNT(*) AS jumlah_korelasi,
               ROUND(AVG(haversine_km)::numeric, 2) AS avg_jarak_km,
               ROUND(AVG(match_confidence)::numeric, 3) AS avg_confidence
        FROM fact_correlated_incidents
        GROUP BY match_type, matched_sources
        ORDER BY jumlah_korelasi DESC
        \"\"\",
        conn,
    )
    df_match_examples = pd.read_sql(
        \"\"\"
        SELECT c.match_type, c.matched_sources, e.hazard_type, e.extracted_region,
               ROUND(c.haversine_km::numeric, 1) AS jarak_km,
               ROUND(c.time_delta_hours::numeric, 2) AS delta_jam,
               c.match_confidence, w.obs_date, w.precip_mm, w.wind_max_kmh, w.weather_category
        FROM fact_correlated_incidents c
        JOIN fact_disaster_events e ON e.event_uid = c.event_uid
        LEFT JOIN fact_weather_daily w ON w.weather_id = c.weather_id
        ORDER BY c.match_confidence DESC
        LIMIT 12
        \"\"\",
        conn,
    )
    df_extreme_cities = pd.read_sql(
        \"\"\"
        SELECT l.city_name, l.province,
               COUNT(*) AS total_hari,
               SUM(CASE WHEN w.is_extreme_weather THEN 1 ELSE 0 END) AS hari_cuaca_ekstrem,
               ROUND(MAX(w.precip_mm)::numeric, 1) AS max_hujan_mm,
               ROUND(MAX(w.wind_max_kmh)::numeric, 1) AS max_angin_kmh
        FROM fact_weather_daily w
        JOIN dim_locations l ON l.location_id = w.location_id
        GROUP BY l.city_name, l.province
        ORDER BY hari_cuaca_ekstrem DESC
        \"\"\",
        conn,
    )

print("=== RINGKASAN ENTITY MATCHING & KORELASI SPASIAL-TEMPORAL ===")
display(df_match_summary)
print("\\n=== SAMPEL INSIDEN TERKORELASI & TERDEDUPLIKASI ===")
display(df_match_examples)
print("\\n=== REKAPITULASI CUACA EKSTREM 10 KOTA INDONESIA (2024-2025) ===")
display(df_extreme_cities)

fig, ax = plt.subplots(figsize=(10, 4.2), dpi=130)
bars = ax.bar(df_extreme_cities["city_name"], df_extreme_cities["hari_cuaca_ekstrem"], color="#c2410c", edgecolor="#7c2d12")
ax.set_title("Jumlah Hari Cuaca Ekstrem per Kota Pemantauan (2024–2025, Open-Meteo ERA5)", fontsize=11, fontweight="bold")
ax.set_ylabel("Jumlah Hari Cuaca Ekstrem")
ax.set_xlabel("Kota Pemantauan")
ax.grid(axis="y", linestyle="--", alpha=0.4)
for b in bars:
    h = b.get_height()
    ax.annotate(f"{int(h)}", (b.get_x() + b.get_width() / 2, h), ha="center", va="bottom", fontsize=8.5, fontweight="bold")
plt.tight_layout()
plt.savefig("/app/notebooks/output/extreme_weather_10cities.png", dpi=150, bbox_inches="tight")
plt.show()"""),
    ]
    save_nb("01_pipeline_etl_demo.ipynb", cells)


def build_nb2():
    cells = [
        md_cell("""# 02. Evaluasi Performance Benchmark (Skenario B0 – B3)

**Mata Kuliah:** Komputasi Berbasis Jaringan — Prodi S2 Informatika, Universitas Negeri Surabaya  
**Studi Kasus:** Sistem Aggregator Data Kebencanaan & Cuaca Multimodal Indonesia (2024–2025)

Notebook ini menganalisis dan memvisualisasikan hasil pengujian performa (**Performance Benchmark**) yang tersimpan di tabel PostgreSQL `benchmark_metrics` untuk membuktikan secara kuantitatif kebermanfaatan pola *messaging* AMQP dan paralelisasi *worker*:
- **B0:** Baseline Sinkron (Python 1 *thread*, tanpa RabbitMQ/Celery)
- **B1:** Single-Worker Queue (Celery + RabbitMQ, 1 antrean tunggal, `concurrency=1`)
- **B2-C2 / B2-C4 / B2-C8:** Multi-Worker Topic & Direct Routing (3 antrean modalitas + 1 antrean Load) pada variasi `concurrency = 2, 4, 8`
- **B3:** Burst Traffic 24 Bulan Serentak + Pengujian Fault-Tolerance & Dead-Letter Queue (`q_dead_letter`)"""),

        code_cell("""import os
import sys
import warnings
import requests
import pandas as pd
import matplotlib.pyplot as plt

warnings.filterwarnings("ignore", category=UserWarning)

if "/app" not in sys.path:
    sys.path.insert(0, "/app")

from src.db import get_conn, get_table_counts

RABBITMQ_API = os.getenv("RABBITMQ_API_URL", "http://guest:guest@rabbitmq:15672/api")

with get_conn() as conn:
    df_bench = pd.read_sql(
        \"\"\"
        SELECT run_id, scenario_code, scenario_name, mode, concurrency,
               exchange_type, total_records,
               ROUND(duration_sec::numeric, 3) AS duration_sec,
               ROUND(throughput_rps::numeric, 2) AS throughput_rps,
               ROUND(avg_latency_ms::numeric, 2) AS avg_latency_ms,
               ROUND(speedup_factor::numeric, 2) AS speedup_factor,
               peak_queue_depth, notes
        FROM benchmark_metrics
        ORDER BY run_id ASC
        \"\"\",
        conn,
    )

print(f"Total skenario terekam di benchmark_metrics: {len(df_bench)}")
display(df_bench[["scenario_code", "scenario_name", "concurrency", "total_records", "duration_sec", "throughput_rps", "avg_latency_ms", "speedup_factor", "peak_queue_depth"]])"""),

        md_cell("""## 1. Visualisasi Perbandingan Performa (Execution Time, Throughput, Speedup, dan Latency)"""),

        code_cell("""fig, axes = plt.subplots(2, 2, figsize=(13.5, 8.2), dpi=140)
codes = df_bench["scenario_code"].tolist()
colors = ["#64748b", "#d97706", "#2563eb", "#1d4ed8", "#15803d", "#7c3aed"][:len(codes)]

# Panel A: Total Execution Time
ax = axes[0, 0]
bars = ax.bar(codes, df_bench["duration_sec"], color=colors, edgecolor="#1e293b")
ax.set_title("A. Total Execution Time (Lebih Kecil Lebih Baik)", fontsize=10.5, fontweight="bold")
ax.set_ylabel("Durasi Total (detik)")
ax.grid(axis="y", linestyle="--", alpha=0.4)
for b in bars:
    v = b.get_height()
    ax.annotate(f"{v:.2f}s", (b.get_x() + b.get_width() / 2, v), ha="center", va="bottom", fontsize=8.5, fontweight="bold")

# Panel B: Throughput (records/sec)
ax = axes[0, 1]
bars = ax.bar(codes, df_bench["throughput_rps"], color=colors, edgecolor="#1e293b")
ax.set_title("B. Throughput Pemrosesan (Lebih Besar Lebih Baik)", fontsize=10.5, fontweight="bold")
ax.set_ylabel("Throughput (records / detik)")
ax.grid(axis="y", linestyle="--", alpha=0.4)
for b in bars:
    v = b.get_height()
    ax.annotate(f"{v:,.0f}", (b.get_x() + b.get_width() / 2, v), ha="center", va="bottom", fontsize=8.5, fontweight="bold")

# Panel C: Speedup Factor (S = T_sync / T_parallel)
ax = axes[1, 0]
bars = ax.bar(codes, df_bench["speedup_factor"], color=colors, edgecolor="#1e293b")
ax.axhline(1.0, color="#dc2626", linestyle="--", linewidth=1.2, label="Baseline Sync (1.0x)")
ax.set_title("C. Speedup Factor terhadap Baseline Sinkron (B0)", fontsize=10.5, fontweight="bold")
ax.set_ylabel("Speedup (x kali lebih cepat)")
ax.legend(fontsize=8.5)
ax.grid(axis="y", linestyle="--", alpha=0.4)
for b in bars:
    v = b.get_height()
    ax.annotate(f"{v:.2f}x", (b.get_x() + b.get_width() / 2, v), ha="center", va="bottom", fontsize=8.5, fontweight="bold")

# Panel D: Average Chunk Latency (ms)
ax = axes[1, 1]
bars = ax.bar(codes, df_bench["avg_latency_ms"], color=colors, edgecolor="#1e293b")
ax.set_title("D. Rata-Rata Latensi Eksekusi per Chunk (ms)", fontsize=10.5, fontweight="bold")
ax.set_ylabel("Avg Chunk Latency (ms)")
ax.grid(axis="y", linestyle="--", alpha=0.4)
for b in bars:
    v = b.get_height()
    ax.annotate(f"{v:.1f} ms", (b.get_x() + b.get_width() / 2, v), ha="center", va="bottom", fontsize=8.5, fontweight="bold")

plt.suptitle("HASIL PERFORMANCE BENCHMARK PIPELINE ETL MULTIMODAL (DATASET 2 TAHUN 2024–2025)", fontsize=12.5, fontweight="bold", y=1.01)
plt.tight_layout()
plt.savefig("/app/notebooks/output/benchmark_comparison.png", dpi=160, bbox_inches="tight")
plt.show()"""),

        md_cell("""## 2. Verifikasi Fault-Tolerance, Dead-Letter Queue (DLQ), Audit Trail (`raw.#`), dan Zero Data Loss"""),

        code_cell("""queues = requests.get(f"{RABBITMQ_API}/queues", timeout=5).json()
q_rows = [
    {
        "Queue": q["name"],
        "Messages Ready": q.get("messages_ready", 0),
        "Messages Unacked": q.get("messages_unacknowledged", 0),
        "Consumers": q.get("consumers", 0),
        "Durable": q.get("durable", True),
    }
    for q in queues if q["name"].startswith("q_")
]
print("=== STATUS ANTREAN RABBITMQ PASCA BENCHMARK B3 ===")
display(pd.DataFrame(q_rows).sort_values("Queue").reset_index(drop=True))

counts = get_table_counts()
print("\\n=== VALIDASI INTEGRITAS & ZERO DATA LOSS DI POSTGRESQL ===")
display(pd.DataFrame([{"Tabel": k, "Total Record": v} for k, v in counts.items()]))

# Tampilkan catatan detail dari B3
b3_notes = df_bench.loc[df_bench["scenario_code"] == "B3", "notes"].values
if len(b3_notes):
    print("\\nRingkasan B3 (Burst & Fault-Tolerance):", b3_notes[0])"""),

        md_cell("""## 3. Kesimpulan Analisis Performa

1. **Overhead vs Skalabilitas (B0 vs B1):** Pada mode *single worker* (`B1`, `concurrency=1`), terdapat sedikit *overhead* serialisasi pesan AMQP dan koordinasi broker dibandingkan eksekusi lokal satu thread (`B0`), namun sistem memperoleh *decoupling* dan ketahanan antrean.
2. **Keuntungan Paralelisme & Pemisahan Antrean (B2):** Pemisahan modalitas melalui **Topic Exchange** (`q_transform_spatial`, `q_transform_timeseries`, `q_transform_nlp_alert`) dikombinasikan dengan **Direct Exchange** (`q_load_rdbms`) dan peningkatan `concurrency` (`2 → 4 → 8`) secara signifikan menurunkan waktu eksekusi total serta meningkatkan *throughput* (*records/detik*) dan *speedup factor*.
3. **Reliabilitas & Fault-Tolerance (B3):** Pada skenario *burst* 24 bulan serentak, antrean RabbitMQ mampu menyerap lonjakan pesan dengan aman, *poison pill* yang sengaja dikirim otomatis terisolasi pada **Dead-Letter Queue (`q_dead_letter`)** via `etl_dlx` tanpa mengganggu pekerja lain, seluruh salinan payload mentah terekam di `raw_staging_archive` melalui wildcard `raw.#`, dan mekanisme *idempotent UPSERT* menjamin **Zero Data Loss** dan bebas duplikasi di PostgreSQL."""),
    ]
    save_nb("02_performance_benchmark.ipynb", cells)


if __name__ == "__main__":
    build_nb1()
    build_nb2()
