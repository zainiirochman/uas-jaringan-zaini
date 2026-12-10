"""
Utilitas Koneksi & Operasi Batch UPSERT Idempotent untuk PostgreSQL 16.
"""
import json
import os
from contextlib import contextmanager
from typing import Dict, List, Tuple

import psycopg2
from psycopg2.extras import RealDictCursor, execute_values


def get_db_params() -> Dict:
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "disaster_dw"),
        "user": os.getenv("POSTGRES_USER", "etl_user"),
        "password": os.getenv("POSTGRES_PASSWORD", "etl_password"),
    }


@contextmanager
def get_conn():
    conn = psycopg2.connect(**get_db_params())
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


_LOCATION_MAP_CACHE: Dict[str, int] = {}


def get_location_map(force_refresh: bool = False) -> Dict[str, int]:
    """Mengembalikan mapping city_name -> location_id dari tabel dim_locations (di-cache in-memory)."""
    global _LOCATION_MAP_CACHE
    if _LOCATION_MAP_CACHE and not force_refresh:
        return _LOCATION_MAP_CACHE
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT city_name, location_id FROM dim_locations")
            _LOCATION_MAP_CACHE = {row[0]: row[1] for row in cur.fetchall()}
    return _LOCATION_MAP_CACHE


def insert_raw_staging(source: str, routing_key: str, payload: dict) -> int:
    sql = """
        INSERT INTO raw_staging_archive (source, routing_key, payload)
        VALUES (%s, %s, %s::jsonb)
        RETURNING archive_id
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (source, routing_key, json.dumps(payload, default=str)))
            return cur.fetchone()[0]


def upsert_disaster_events(records: List[Dict]) -> int:
    """Batch UPSERT idempotent ke tabel fact_disaster_events."""
    if not records:
        return 0
    loc_map = get_location_map()

    # Deduplikasi intra-batch berdasarkan event_uid agar ON CONFLICT tidak error dalam 1 batch
    dedup = {}
    for r in records:
        dedup[r["event_uid"]] = r
    rows = []
    for r in dedup.values():
        loc_id = loc_map.get(r.get("nearest_city"))
        rows.append(
            (
                r["event_uid"],
                r["source"],
                r.get("external_id"),
                r["hazard_type"],
                r.get("alert_level", "Green"),
                r["event_time_utc"],
                r["event_time_wib"],
                r["latitude"],
                r["longitude"],
                r.get("depth_km"),
                r.get("magnitude"),
                r.get("raw_text"),
                r.get("clean_text"),
                r.get("extracted_region"),
                r.get("nlp_keywords") or [],
                r.get("severity_score", 0.0),
                r.get("severity_label", "LOW"),
                loc_id,
                r.get("nearest_city_km"),
            )
        )

    sql = """
        INSERT INTO fact_disaster_events (
            event_uid, source, external_id, hazard_type, alert_level,
            event_time_utc, event_time_wib, latitude, longitude, depth_km,
            magnitude, raw_text, clean_text, extracted_region, nlp_keywords,
            severity_score, severity_label, location_id, nearest_city_km
        ) VALUES %s
        ON CONFLICT (event_uid) DO UPDATE SET
            alert_level = EXCLUDED.alert_level,
            clean_text = EXCLUDED.clean_text,
            extracted_region = EXCLUDED.extracted_region,
            nlp_keywords = EXCLUDED.nlp_keywords,
            severity_score = EXCLUDED.severity_score,
            severity_label = EXCLUDED.severity_label,
            location_id = EXCLUDED.location_id,
            nearest_city_km = EXCLUDED.nearest_city_km,
            updated_at = NOW()
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=250)
    return len(rows)


def upsert_weather_daily(records: List[Dict]) -> int:
    """Batch UPSERT idempotent ke tabel fact_weather_daily."""
    if not records:
        return 0
    loc_map = get_location_map()

    dedup = {}
    for r in records:
        loc_id = loc_map.get(r.get("city_name"))
        if loc_id is None:
            continue
        dedup[(loc_id, r["obs_date"])] = (loc_id, r)

    rows = [
        (
            loc_id,
            r["obs_date"],
            r.get("precip_mm", 0.0),
            r.get("temp_max_c"),
            r.get("temp_min_c"),
            r.get("wind_max_kmh"),
            r.get("wmo_code"),
            r.get("weather_category"),
            bool(r.get("is_extreme_weather", False)),
        )
        for (loc_id, r) in dedup.values()
    ]
    if not rows:
        return 0

    sql = """
        INSERT INTO fact_weather_daily (
            location_id, obs_date, precip_mm, temp_max_c, temp_min_c,
            wind_max_kmh, wmo_code, weather_category, is_extreme_weather
        ) VALUES %s
        ON CONFLICT (location_id, obs_date) DO UPDATE SET
            precip_mm = EXCLUDED.precip_mm,
            temp_max_c = EXCLUDED.temp_max_c,
            temp_min_c = EXCLUDED.temp_min_c,
            wind_max_kmh = EXCLUDED.wind_max_kmh,
            wmo_code = EXCLUDED.wmo_code,
            weather_category = EXCLUDED.weather_category,
            is_extreme_weather = EXCLUDED.is_extreme_weather,
            updated_at = NOW()
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=500)
    return len(rows)


def upsert_correlated_incidents(records: List[Dict]) -> int:
    """Batch UPSERT idempotent ke tabel fact_correlated_incidents."""
    if not records:
        return 0

    dedup = {}
    for r in records:
        key = (r["event_uid"], r.get("weather_id"), r["match_type"])
        dedup[key] = r

    rows = [
        (
            r["event_uid"],
            r.get("weather_id"),
            r.get("matched_provider_ids") or [],
            r.get("matched_sources"),
            r["match_type"],
            r.get("haversine_km"),
            r.get("time_delta_hours"),
            r.get("match_confidence", 0.0),
        )
        for r in dedup.values()
    ]

    sql = """
        INSERT INTO fact_correlated_incidents (
            event_uid, weather_id, matched_provider_ids, matched_sources,
            match_type, haversine_km, time_delta_hours, match_confidence
        ) VALUES %s
        ON CONFLICT (event_uid, weather_id, match_type) DO UPDATE SET
            matched_provider_ids = EXCLUDED.matched_provider_ids,
            matched_sources = EXCLUDED.matched_sources,
            haversine_km = EXCLUDED.haversine_km,
            time_delta_hours = EXCLUDED.time_delta_hours,
            match_confidence = EXCLUDED.match_confidence
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=250)
    return len(rows)


def insert_benchmark_metric(m: Dict) -> int:
    sql = """
        INSERT INTO benchmark_metrics (
            scenario_code, scenario_name, mode, concurrency, exchange_type,
            total_records, duration_sec, throughput_rps, avg_latency_ms,
            speedup_factor, peak_queue_depth, notes
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING run_id
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                (
                    m["scenario_code"],
                    m["scenario_name"],
                    m["mode"],
                    m.get("concurrency", 1),
                    m["exchange_type"],
                    m["total_records"],
                    m["duration_sec"],
                    m["throughput_rps"],
                    m["avg_latency_ms"],
                    m.get("speedup_factor", 1.0),
                    m.get("peak_queue_depth", 0),
                    m.get("notes", ""),
                ),
            )
            return cur.fetchone()[0]


def fetch_events_and_weather() -> Tuple[List[Dict], List[Dict]]:
    """Mengambil seluruh rekaman bencana & cuaca dari PostgreSQL untuk entity matching."""
    with get_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT event_uid, source, external_id, hazard_type, event_time_utc,
                       latitude, longitude, raw_text, location_id, nearest_city_km
                FROM fact_disaster_events
                """
            )
            events = [dict(row) for row in cur.fetchall()]

            cur.execute(
                """
                SELECT weather_id, location_id, obs_date, precip_mm, wind_max_kmh,
                       wmo_code, is_extreme_weather
                FROM fact_weather_daily
                """
            )
            weather = [dict(row) for row in cur.fetchall()]
    return events, weather


def truncate_fact_tables(include_metrics: bool = False):
    """Membersihkan tabel fakta/staging sebelum eksekusi ulang eksperimen bersih."""
    tables = ["fact_correlated_incidents", "fact_disaster_events", "fact_weather_daily", "raw_staging_archive"]
    if include_metrics:
        tables.append("benchmark_metrics")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {', '.join(tables)} RESTART IDENTITY CASCADE")


def get_table_counts() -> Dict[str, int]:
    tables = [
        "raw_staging_archive",
        "dim_locations",
        "fact_disaster_events",
        "fact_weather_daily",
        "fact_correlated_incidents",
        "benchmark_metrics",
    ]
    counts = {}
    with get_conn() as conn:
        with conn.cursor() as cur:
            for t in tables:
                cur.execute(f"SELECT COUNT(*) FROM {t}")
                counts[t] = cur.fetchone()[0]
    return counts
