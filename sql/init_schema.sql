-- ============================================================================
-- Skema Basis Data Relasional (PostgreSQL 16)
-- Sistem Aggregator Data Kebencanaan & Cuaca Multimodal Indonesia (2024-2025)
-- Mata Kuliah: Komputasi Berbasis Jaringan (S2 Informatika UNESA)
-- ============================================================================

-- 1. Tabel Arsip Payload Mentah (Raw Data Dump / Audit Trail via RabbitMQ raw.#)
CREATE TABLE IF NOT EXISTS raw_staging_archive (
    archive_id      BIGSERIAL PRIMARY KEY,
    source          VARCHAR(50) NOT NULL,
    routing_key     VARCHAR(120) NOT NULL,
    payload         JSONB NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_staging_source ON raw_staging_archive (source);
CREATE INDEX IF NOT EXISTS idx_raw_staging_ingested ON raw_staging_archive (ingested_at DESC);

-- 2. Tabel Dimensi Lokasi (10 Kota Pemantauan Rawan Bencana Indonesia)
CREATE TABLE IF NOT EXISTS dim_locations (
    location_id     SERIAL PRIMARY KEY,
    city_name       VARCHAR(80) NOT NULL UNIQUE,
    province        VARCHAR(100) NOT NULL,
    island          VARCHAR(60) NOT NULL,
    latitude        DOUBLE PRECISION NOT NULL,
    longitude       DOUBLE PRECISION NOT NULL
);

INSERT INTO dim_locations (city_name, province, island, latitude, longitude) VALUES
    ('Medan',     'Sumatera Utara',   'Sumatera',  3.5952,  98.6722),
    ('Padang',    'Sumatera Barat',   'Sumatera', -0.9471, 100.4172),
    ('Jakarta',   'DKI Jakarta',      'Jawa',     -6.2088, 106.8456),
    ('Bandung',   'Jawa Barat',       'Jawa',     -6.9175, 107.6191),
    ('Semarang',  'Jawa Tengah',      'Jawa',     -6.9667, 110.4167),
    ('Surabaya',  'Jawa Timur',       'Jawa',     -7.2575, 112.7521),
    ('Denpasar',  'Bali',             'Bali',     -8.6705, 115.2126),
    ('Makassar',  'Sulawesi Selatan', 'Sulawesi', -5.1477, 119.4327),
    ('Palu',      'Sulawesi Tengah',  'Sulawesi', -0.8917, 119.8707),
    ('Jayapura',  'Papua',            'Papua',    -2.5337, 140.7181)
ON CONFLICT (city_name) DO NOTHING;

-- 3. Tabel Fakta Kejadian Bencana Terstandarisasi (USGS, GDACS, NASA EONET + NLP)
CREATE TABLE IF NOT EXISTS fact_disaster_events (
    event_uid       VARCHAR(120) PRIMARY KEY,
    source          VARCHAR(30) NOT NULL,
    external_id     VARCHAR(100),
    hazard_type     VARCHAR(40) NOT NULL,
    alert_level     VARCHAR(20) NOT NULL DEFAULT 'Green',
    event_time_utc  TIMESTAMPTZ NOT NULL,
    event_time_wib  TIMESTAMP NOT NULL,
    latitude        DOUBLE PRECISION NOT NULL,
    longitude       DOUBLE PRECISION NOT NULL,
    depth_km        DOUBLE PRECISION,
    magnitude       DOUBLE PRECISION,
    raw_text        TEXT,
    clean_text      TEXT,
    extracted_region VARCHAR(120),
    nlp_keywords    TEXT[] DEFAULT '{}',
    severity_score  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    severity_label  VARCHAR(20) NOT NULL DEFAULT 'LOW',
    location_id     INTEGER REFERENCES dim_locations(location_id),
    nearest_city_km DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_events_source ON fact_disaster_events (source);
CREATE INDEX IF NOT EXISTS idx_events_hazard ON fact_disaster_events (hazard_type);
CREATE INDEX IF NOT EXISTS idx_events_time ON fact_disaster_events (event_time_utc);
CREATE INDEX IF NOT EXISTS idx_events_location ON fact_disaster_events (location_id);
CREATE INDEX IF NOT EXISTS idx_events_coords ON fact_disaster_events (latitude, longitude);

-- 4. Tabel Fakta Cuaca Harian Historis (Open-Meteo ERA5, 2024-2025)
CREATE TABLE IF NOT EXISTS fact_weather_daily (
    weather_id         BIGSERIAL PRIMARY KEY,
    location_id        INTEGER NOT NULL REFERENCES dim_locations(location_id),
    obs_date           DATE NOT NULL,
    precip_mm          DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    temp_max_c         DOUBLE PRECISION,
    temp_min_c         DOUBLE PRECISION,
    wind_max_kmh       DOUBLE PRECISION,
    wmo_code           INTEGER,
    weather_category   VARCHAR(50),
    is_extreme_weather BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_weather_loc_date UNIQUE (location_id, obs_date)
);

CREATE INDEX IF NOT EXISTS idx_weather_date ON fact_weather_daily (obs_date);
CREATE INDEX IF NOT EXISTS idx_weather_extreme ON fact_weather_daily (is_extreme_weather) WHERE is_extreme_weather = TRUE;

-- 5. Tabel Fakta Korelasi Insiden & Deduplikasi Lintas Sumber (Entity Matching)
CREATE TABLE IF NOT EXISTS fact_correlated_incidents (
    match_id             BIGSERIAL PRIMARY KEY,
    event_uid            VARCHAR(120) NOT NULL REFERENCES fact_disaster_events(event_uid) ON DELETE CASCADE,
    weather_id           BIGINT REFERENCES fact_weather_daily(weather_id) ON DELETE SET NULL,
    matched_provider_ids TEXT[] DEFAULT '{}',
    matched_sources      VARCHAR(120),
    match_type           VARCHAR(40) NOT NULL,
    haversine_km         DOUBLE PRECISION,
    time_delta_hours     DOUBLE PRECISION,
    match_confidence     DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_corr_event_weather_type UNIQUE NULLS NOT DISTINCT (event_uid, weather_id, match_type)
);

CREATE INDEX IF NOT EXISTS idx_corr_event ON fact_correlated_incidents (event_uid);
CREATE INDEX IF NOT EXISTS idx_corr_type ON fact_correlated_incidents (match_type);

-- 6. Tabel Metrik Evaluasi Performance Benchmark (Skenario B0-B3)
CREATE TABLE IF NOT EXISTS benchmark_metrics (
    run_id          BIGSERIAL PRIMARY KEY,
    scenario_code   VARCHAR(20) NOT NULL,
    scenario_name   VARCHAR(120) NOT NULL,
    mode            VARCHAR(40) NOT NULL,
    concurrency     INTEGER NOT NULL DEFAULT 1,
    exchange_type   VARCHAR(60) NOT NULL,
    total_records   INTEGER NOT NULL,
    duration_sec    DOUBLE PRECISION NOT NULL,
    throughput_rps  DOUBLE PRECISION NOT NULL,
    avg_latency_ms  DOUBLE PRECISION NOT NULL,
    speedup_factor  DOUBLE PRECISION DEFAULT 1.0,
    peak_queue_depth INTEGER DEFAULT 0,
    notes           TEXT,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bench_scenario ON benchmark_metrics (scenario_code, recorded_at DESC);
