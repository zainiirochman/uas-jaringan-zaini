"""
Modul Transform (Pre-Processor, NLP Sederhana, dan Entity Matching) — Tahap T pada ETL.
Mengonsumsi pesan dari RabbitMQ Topic Exchange (`etl_topic`):
  - `q_transform_spatial`    (binding: raw.seismic.*, raw.event.*)
  - `q_transform_timeseries` (binding: raw.weather.*)
  - `q_transform_nlp_alert`  (binding: raw.alert.#)
Lalu mengirim hasil bersih ke Direct Exchange (`etl_direct`) -> `q_load_rdbms`.
"""
import hashlib
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List

from celery.exceptions import Reject

from src.celery_app import app
from src.locations import WMO_WEATHER_MAP, find_nearest_city
from src.nlp_engine import (
    compute_severity,
    extract_region_ner,
    extract_tfidf_keywords_batch,
    strip_html_and_clean,
)

WIB = timezone(timedelta(hours=7))

GDACS_TYPE_MAP = {
    "EQ": "Earthquake",
    "FL": "Flood",
    "TC": "Cyclone",
    "VO": "Volcano",
    "DR": "Drought",
    "WF": "Wildfire",
}

EONET_CAT_MAP = {
    "earthquakes": "Earthquake",
    "floods": "Flood",
    "severeStorms": "Cyclone",
    "volcanoes": "Volcano",
    "wildfires": "Wildfire",
    "landslides": "Landslide",
    "drought": "Drought",
}


def _safe_float(val, default=None):
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (ValueError, TypeError):
        return default


def _safe_int(val, default=None):
    try:
        if val is None or val == "":
            return default
        return int(float(val))
    except (ValueError, TypeError):
        return default


def _parse_iso_utc(date_str: str) -> datetime:
    if not date_str:
        return datetime(2024, 1, 1, tzinfo=timezone.utc)
    s = date_str.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return datetime(2024, 1, 1, tzinfo=timezone.utc)


# ===========================================================================
# Fungsi Transformasi Murni (dipakai oleh Worker Celery DAN Baseline Sync B0)
# ===========================================================================
def transform_usgs_records(features: List[Dict]) -> List[Dict]:
    """Standarisasi GeoJSON 3D USGS + NLP NER/TF-IDF/Severity + Haversine kota terdekat."""
    if not features:
        return []

    raw_texts = []
    parsed_items = []
    for f in features:
        props = f.get("properties") or {}
        coords = (f.get("geometry") or {}).get("coordinates") or [0.0, 0.0, 0.0]
        lon = _safe_float(coords[0], 0.0)
        lat = _safe_float(coords[1], 0.0)
        depth = _safe_float(coords[2] if len(coords) > 2 else None, 0.0)
        mag = _safe_float(props.get("mag"), 0.0)
        ms = props.get("time") or 0
        dt_utc = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
        dt_wib = dt_utc.astimezone(WIB)

        place = props.get("place") or props.get("title") or "Indonesia"
        title = props.get("title") or place
        raw_txt = f"{title} {place}"
        clean_txt = strip_html_and_clean(raw_txt)
        raw_texts.append(clean_txt)

        ext_id = str(f.get("id") or hashlib.md5(f"{ms}_{lat}_{lon}".encode()).hexdigest()[:12])
        alert = (props.get("alert") or "Green").capitalize()
        if alert not in ("Green", "Orange", "Red", "Yellow"):
            alert = "Green"
        if alert == "Yellow":
            alert = "Orange"

        nearest_city, dist_km = find_nearest_city(lat, lon)
        region = extract_region_ner(place)
        sev_score, sev_label = compute_severity("Earthquake", alert, mag, clean_txt)

        parsed_items.append(
            {
                "event_uid": f"usgs_{ext_id}",
                "source": "USGS",
                "external_id": ext_id,
                "hazard_type": "Earthquake",
                "alert_level": alert,
                "event_time_utc": dt_utc.isoformat(),
                "event_time_wib": dt_wib.replace(tzinfo=None).isoformat(),
                "latitude": round(lat, 5),
                "longitude": round(lon, 5),
                "depth_km": round(depth, 2) if depth is not None else None,
                "magnitude": round(mag, 2) if mag is not None else None,
                "raw_text": title,
                "clean_text": clean_txt,
                "extracted_region": region,
                "severity_score": sev_score,
                "severity_label": sev_label,
                "nearest_city": nearest_city,
                "nearest_city_km": dist_km,
            }
        )

    keywords_batch = extract_tfidf_keywords_batch(raw_texts, top_k=5)
    for item, kws in zip(parsed_items, keywords_batch):
        item["nlp_keywords"] = kws
    return parsed_items


def transform_eonet_records(events: List[Dict]) -> List[Dict]:
    """Standarisasi JSON NASA EONET v3 + NLP NER/TF-IDF + Haversine kota terdekat."""
    if not events:
        return []

    clean_texts = []
    parsed_items = []
    for ev in events:
        ext_id = str(ev.get("id") or "")
        title = ev.get("title") or "Natural Event Indonesia"
        desc = ev.get("description") or ""
        cats = ev.get("categories") or []
        cat_id = cats[0].get("id", "other") if cats else "other"
        hazard_type = EONET_CAT_MAP.get(cat_id, cat_id.title())

        geoms = ev.get("geometry") or []
        if not geoms:
            continue
        g0 = geoms[0]
        dt_utc = _parse_iso_utc(g0.get("date", ""))
        dt_wib = dt_utc.astimezone(WIB)
        coords = g0.get("coordinates") or [106.8456, -6.2088]
        # Tangani Polygon/MultiPoint vs Point
        if coords and isinstance(coords[0], list):
            while isinstance(coords[0], list):
                coords = coords[0]
        lon = _safe_float(coords[0], 106.8456)
        lat = _safe_float(coords[1], -6.2088)
        mag = _safe_float(g0.get("magnitudeValue"), None)

        raw_txt = f"{title} {desc}".strip()
        clean_txt = strip_html_and_clean(raw_txt)
        clean_texts.append(clean_txt)

        nearest_city, dist_km = find_nearest_city(lat, lon)
        region = extract_region_ner(raw_txt)
        alert = "Orange" if hazard_type in ("Cyclone", "Volcano", "Flood") else "Green"
        sev_score, sev_label = compute_severity(hazard_type, alert, None, clean_txt)

        parsed_items.append(
            {
                "event_uid": f"eonet_{ext_id}",
                "source": "NASA_EONET",
                "external_id": ext_id,
                "hazard_type": hazard_type,
                "alert_level": alert,
                "event_time_utc": dt_utc.isoformat(),
                "event_time_wib": dt_wib.replace(tzinfo=None).isoformat(),
                "latitude": round(lat, 5),
                "longitude": round(lon, 5),
                "depth_km": None,
                "magnitude": round(mag, 2) if mag is not None else None,
                "raw_text": raw_txt,
                "clean_text": clean_txt,
                "extracted_region": region,
                "severity_score": sev_score,
                "severity_label": sev_label,
                "nearest_city": nearest_city,
                "nearest_city_km": dist_km,
            }
        )

    keywords_batch = extract_tfidf_keywords_batch(clean_texts, top_k=5)
    for item, kws in zip(parsed_items, keywords_batch):
        item["nlp_keywords"] = kws
    return parsed_items


def transform_weather_records(rows: List[Dict]) -> List[Dict]:
    """Standarisasi Deret Waktu CSV Open-Meteo + Pemetaan WMO + Deteksi Cuaca Ekstrem."""
    out = []
    for r in rows:
        obs_date = (r.get("time") or "")[:10]
        city_name = r.get("city_name")
        if not obs_date or not city_name:
            continue

        precip = _safe_float(r.get("precipitation_sum"), 0.0) or 0.0
        tmax = _safe_float(r.get("temperature_2m_max"), None)
        tmin = _safe_float(r.get("temperature_2m_min"), None)
        wind = _safe_float(r.get("wind_speed_10m_max"), 0.0) or 0.0
        wmo = _safe_int(r.get("weather_code"), 0) or 0

        category = WMO_WEATHER_MAP.get(wmo, f"Kode WMO {wmo}")
        # Kriteria Cuaca Ekstrem sesuai Proposal Subbab 2.3C:
        # curah hujan >= 50 mm/hari ATAU angin >= 45 km/jam ATAU kode WMO badai petir (95-99)
        is_extreme = bool(precip >= 50.0 or wind >= 45.0 or wmo in (95, 96, 99))

        out.append(
            {
                "city_name": city_name,
                "obs_date": obs_date,
                "precip_mm": round(precip, 2),
                "temp_max_c": round(tmax, 2) if tmax is not None else None,
                "temp_min_c": round(tmin, 2) if tmin is not None else None,
                "wind_max_kmh": round(wind, 2),
                "wmo_code": wmo,
                "weather_category": category,
                "is_extreme_weather": is_extreme,
            }
        )
    return out


def transform_gdacs_records(features: List[Dict]) -> List[Dict]:
    """Standarisasi & Pipeline NLP Penuh pada Laporan Peringatan Multi-Bencana GDACS."""
    if not features:
        return []

    clean_texts = []
    parsed_items = []
    for f in features:
        props = f.get("properties") or {}
        coords = (f.get("geometry") or {}).get("coordinates") or [106.8456, -6.2088]
        lon = _safe_float(coords[0], 106.8456)
        lat = _safe_float(coords[1], -6.2088)

        etype = (props.get("eventtype") or "OT").upper()
        hazard_type = GDACS_TYPE_MAP.get(etype, etype)
        ext_id = str(props.get("eventid") or hashlib.md5(str(props).encode()).hexdigest()[:10])
        alert = (props.get("alertlevel") or "Green").capitalize()

        dt_utc = _parse_iso_utc(props.get("fromdate") or props.get("todate") or "")
        dt_wib = dt_utc.astimezone(WIB)

        sev_data = props.get("severitydata") or {}
        sev_val = _safe_float(sev_data.get("severity"), None)
        sev_text = sev_data.get("severitytext") or ""

        name = props.get("name") or ""
        desc = props.get("description") or ""
        html_desc = props.get("htmldescription") or ""
        raw_txt = " | ".join(p for p in [name, desc, html_desc, sev_text] if p).strip()
        clean_txt = strip_html_and_clean(raw_txt)
        clean_texts.append(clean_txt)

        mag = sev_val if etype == "EQ" and sev_val and sev_val > 0 else None
        nearest_city, dist_km = find_nearest_city(lat, lon)
        region = extract_region_ner(raw_txt)
        sev_score, sev_label = compute_severity(hazard_type, alert, mag, clean_txt)

        parsed_items.append(
            {
                "event_uid": f"gdacs_{etype.lower()}_{ext_id}",
                "source": "GDACS",
                "external_id": ext_id,
                "hazard_type": hazard_type,
                "alert_level": alert,
                "event_time_utc": dt_utc.isoformat(),
                "event_time_wib": dt_wib.replace(tzinfo=None).isoformat(),
                "latitude": round(lat, 5),
                "longitude": round(lon, 5),
                "depth_km": None,
                "magnitude": round(mag, 2) if mag is not None else None,
                "raw_text": raw_txt[:1000],
                "clean_text": clean_txt,
                "extracted_region": region,
                "severity_score": sev_score,
                "severity_label": sev_label,
                "nearest_city": nearest_city,
                "nearest_city_km": dist_km,
            }
        )

    keywords_batch = extract_tfidf_keywords_batch(clean_texts, top_k=5)
    for item, kws in zip(parsed_items, keywords_batch):
        item["nlp_keywords"] = kws
    return parsed_items


# ===========================================================================
# Celery Transform Tasks (Consume Topic Queues -> Dispatch Direct Load Queue)
# ===========================================================================
@app.task(name="src.transform_tasks.transform_spatial_batch", bind=True, max_retries=3)
def transform_spatial_batch(self, features: List[Dict], batch_id: str = "usgs") -> Dict:
    t0 = time.perf_counter()
    if not isinstance(features, list):
        raise Reject("Payload spatial tidak valid (bukan list), diarahkan ke DLQ", requeue=False)

    cleaned = transform_usgs_records(features)
    load_res = app.send_task(
        "src.load_tasks.load_events_batch",
        args=[cleaned, batch_id],
        exchange="etl_direct",
        exchange_type="direct",
        routing_key="load.rdbms.events",
    )
    return {
        "stage": "transform_spatial",
        "batch_id": batch_id,
        "records": len(cleaned),
        "load_task_id": load_res.id,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


@app.task(name="src.transform_tasks.transform_eonet_batch", bind=True, max_retries=3)
def transform_eonet_batch(self, events: List[Dict], batch_id: str = "eonet") -> Dict:
    t0 = time.perf_counter()
    if not isinstance(events, list):
        raise Reject("Payload EONET tidak valid, diarahkan ke DLQ", requeue=False)

    cleaned = transform_eonet_records(events)
    load_res = app.send_task(
        "src.load_tasks.load_events_batch",
        args=[cleaned, batch_id],
        exchange="etl_direct",
        exchange_type="direct",
        routing_key="load.rdbms.events",
    )
    return {
        "stage": "transform_eonet",
        "batch_id": batch_id,
        "records": len(cleaned),
        "load_task_id": load_res.id,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


@app.task(name="src.transform_tasks.transform_weather_batch", bind=True, max_retries=3)
def transform_weather_batch(self, rows: List[Dict], batch_id: str = "openmeteo") -> Dict:
    t0 = time.perf_counter()
    if not isinstance(rows, list):
        raise Reject("Payload weather tidak valid, diarahkan ke DLQ", requeue=False)

    cleaned = transform_weather_records(rows)
    load_res = app.send_task(
        "src.load_tasks.load_weather_batch",
        args=[cleaned, batch_id],
        exchange="etl_direct",
        exchange_type="direct",
        routing_key="load.rdbms.weather",
    )
    return {
        "stage": "transform_weather",
        "batch_id": batch_id,
        "records": len(cleaned),
        "load_task_id": load_res.id,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


@app.task(name="src.transform_tasks.transform_gdacs_nlp_batch", bind=True, max_retries=3)
def transform_gdacs_nlp_batch(self, features: List[Dict], batch_id: str = "gdacs") -> Dict:
    t0 = time.perf_counter()
    if not isinstance(features, list):
        raise Reject("Payload GDACS corrupt/tidak valid -> diteruskan ke Dead-Letter Queue", requeue=False)

    cleaned = transform_gdacs_records(features)
    load_res = app.send_task(
        "src.load_tasks.load_events_batch",
        args=[cleaned, batch_id],
        exchange="etl_direct",
        exchange_type="direct",
        routing_key="load.rdbms.events",
    )
    return {
        "stage": "transform_gdacs_nlp",
        "batch_id": batch_id,
        "records": len(cleaned),
        "load_task_id": load_res.id,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }
