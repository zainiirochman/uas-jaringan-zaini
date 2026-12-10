# Sistem Aggregator Data Kebencanaan dan Cuaca Multimodal Wilayah Indonesia (2024–2025)
## Pipeline ETL Terdistribusi Berbasis Celery, RabbitMQ, Redis, dan PostgreSQL

**Mata Kuliah:** Komputasi Berbasis Jaringan (UAS Gasal 2026/2027)  
**Program Studi:** S2 Informatika — Fakultas Teknik, Universitas Negeri Surabaya  
**Dosen Pengampu:** Ir. Pradini Puspitaningayu, S.T., M.T., Ph.D. & Ibnu Febry Kurniawan, S.Kom., M.Sc., Ph.D.

### Tim Penyusun (3 Orang)
| No | Nama Anggota | NIM | Peran & Subsistem Utama |
| :-: | :--- | :--- | :--- |
| 1 | **Muhammad Zaini Rochman** | `26051905037` | Infrastruktur Docker, Message Broker RabbitMQ (`Topic`/`Direct`/`DLX`), Periodic Scheduler & Extract |
| 2 | **Hendra Cahyo Setiawan** | `26051905039` | Pre-Processor Transform, Pipeline NLP (Cleaning, Gazetteer NER, TF-IDF, Severity) & Entity Matching |
| 3 | **Hefri Maulana Rizka** | `26051905015` | Feeder RDBMS PostgreSQL, Performance Benchmark (B0–B3), Notebook `.ipynb` & Integrasi Laporan |

---

## 1. Gambaran Sistem & Modalitas Data (Rentang 2 Tahun: 2024–2025)

Sistem mengintegrasikan **3 modalitas data berbeda** dari 4 API publik terbuka (gratis tanpa API key) pada wilayah Indonesia (`lat -11°..+6°`, `lon 95°..141°`):

1. **Geospasial-Seismik 3D (`GeoJSON`)** — **USGS Earthquake Catalog FDSNWS API** (`M >= 4.0`, periode 2024–2025).
2. **Deret Waktu Numerik (`CSV Time-Series`)** — **Open-Meteo Historical Weather Archive ERA5** untuk 10 kota rawan bencana di Indonesia (*Medan, Padang, Jakarta, Bandung, Semarang, Surabaya, Denpasar, Makassar, Palu, Jayapura*).
3. **Teks Naratif & Alert Multi-Bencana (`GeoJSON + HTML` & `JSON`)** — **GDACS Multi-Hazard API** (`EQ, FL, TC, VO`) + **NASA EONET v3 API** untuk *NLP processing* dan *cross-provider entity matching*.

---

## 2. Topologi Message Queue RabbitMQ (`config/celery_config.py`)

| Exchange | Tipe | Queue Tujuan | Binding Key | Fungsi |
| :--- | :--- | :--- | :--- | :--- |
| `etl_topic` | Topic | `q_transform_spatial` | `raw.seismic.*`, `raw.event.*` | Transformasi USGS GeoJSON & NASA EONET |
| `etl_topic` | Topic | `q_transform_timeseries` | `raw.weather.*` | Transformasi CSV Open-Meteo & deteksi cuaca ekstrem |
| `etl_topic` | Topic | `q_transform_nlp_alert` | `raw.alert.#` | Pipeline NLP (HTML strip, NER, TF-IDF, severity) GDACS |
| `etl_topic` | Topic | `q_raw_audit_archive` | `raw.#` | Dedicated AMQP Audit Archiver (`raw_staging_archive` JSONB) |
| `etl_direct` | Direct | `q_load_rdbms` | `load.rdbms.events`, `load.rdbms.weather`, `load.rdbms.correlated` | Feeder Batch UPSERT idempotent ke PostgreSQL 16 |
| `etl_dlx` | Direct (DLX) | `q_dead_letter` | `dlq.failed` | Isolasi pesan gagal/corrupt (*zero data loss*) |

---

## 3. Cara Menjalankan Sistem (Docker Compose)

### 1. Siapkan Environment & Jalankan Stack
```bash
cp .env.example .env
docker compose up -d --build
```

Layanan & Dashboard yang aktif:
- **RabbitMQ Management UI:** `http://localhost:15673` (user: `guest`, pass: `guest`)
- **Celery Flower Monitoring:** `http://localhost:5555`
- **PostgreSQL 16 RDBMS:** `localhost:5433` (`db: disaster_dw`, `user: etl_user`, `pass: etl_password`)
- **Redis Result Backend:** `localhost:6380`

### 2. Unduh Snapshot Data Nyata 2 Tahun (2024–2025)
```bash
docker compose exec worker-extract python -m src.data_snapshot
```

### 3. Jalankan Pipeline ETL Periodik / Burst
- **Mode Periodik Otomatis:** kontainer `celery-beat` memicu ekstraksi 1 jendela bulanan secara berkala.
- **Mode Burst 24 Bulan Serentak:**
  ```bash
  docker compose exec worker-extract python -m src.scheduler --burst
  ```

### 4. Jalankan Suite Performance Benchmark (B0–B3)
```bash
docker compose exec worker-extract python -m src.benchmark --scenario all --concurrency 4 --reset-metrics
```

### 5. Eksekusi Jupyter Notebooks (`.ipynb`)
```bash
docker compose exec worker-extract jupyter nbconvert --to notebook --execute --inplace notebooks/01_pipeline_etl_demo.ipynb
docker compose exec worker-extract jupyter nbconvert --to notebook --execute --inplace notebooks/02_performance_benchmark.ipynb
```

---

## 4. Struktur Repositori
```text
uas-kbj-disaster-aggregator/
├── README.md
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── config/
│   └── celery_config.py
├── sql/
│   └── init_schema.sql
├── src/
│   ├── celery_app.py
│   ├── db.py
│   ├── locations.py
│   ├── nlp_engine.py
│   ├── entity_matcher.py
│   ├── data_snapshot.py
│   ├── extract_tasks.py
│   ├── transform_tasks.py
│   ├── load_tasks.py
│   ├── audit_consumer.py
│   ├── scheduler.py
│   └── benchmark.py
├── notebooks/
│   ├── 01_pipeline_etl_demo.ipynb
│   └── 02_performance_benchmark.ipynb
└── proposal/
    └── Proposal_UAS_KBJ_Aggregator_Kebencanaan.pdf
```
