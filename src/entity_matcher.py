"""
Modul Entity Matching & Spatial-Temporal Grouping Lintas Sumber:
  1. Cross-Provider Deduplication:
     - EONET <-> GDACS (pencocokan ID referensi langsung & kedekatan spasial-temporal)
     - GDACS <-> USGS (pencocokan gempa pada jarak Haversine <= 50 km & delta waktu <= 15 menit)
  2. Spatial-Temporal Disaster-Weather Correlation:
     - Menghubungkan kejadian bencana (fact_disaster_events) dengan observasi cuaca harian
       (fact_weather_daily) pada jarak Haversine <= 150 km dan jendela waktu +/- 24 jam.
"""
from datetime import datetime, timedelta
from typing import Dict, List

from src.locations import haversine_km
from src.nlp_engine import extract_embedded_gdacs_id


def match_cross_provider_events(events: List[Dict]) -> List[Dict]:
    """
    Mencocokkan kejadian yang sama lintas penyedia data (USGS, GDACS, NASA_EONET).
    Mengembalikan daftar pasangan/kelompok korelasi untuk tabel fact_correlated_incidents.
    """
    usgs = [e for e in events if e["source"] == "USGS"]
    gdacs = [e for e in events if e["source"] == "GDACS"]
    eonet = [e for e in events if e["source"] == "NASA_EONET"]

    gdacs_by_ext_id = {str(g.get("external_id") or ""): g for g in gdacs if g.get("external_id")}
    correlations: List[Dict] = []

    # 1. NASA EONET <-> GDACS (Direct Reference ID + Spatial-Temporal Fallback)
    for ev in eonet:
        emb_id = extract_embedded_gdacs_id(ev.get("raw_text") or "")
        if emb_id and emb_id in gdacs_by_ext_id:
            g = gdacs_by_ext_id[emb_id]
            dist = round(haversine_km(ev["latitude"], ev["longitude"], g["latitude"], g["longitude"]), 2)
            t1 = _to_dt(ev["event_time_utc"])
            t2 = _to_dt(g["event_time_utc"])
            delta_h = round(abs((t1 - t2).total_seconds()) / 3600.0, 2)
            correlations.append(
                {
                    "event_uid": g["event_uid"],
                    "weather_id": None,
                    "matched_provider_ids": [g["event_uid"], ev["event_uid"]],
                    "matched_sources": "GDACS+NASA_EONET",
                    "match_type": "CROSS_PROVIDER_ID_MATCH",
                    "haversine_km": dist,
                    "time_delta_hours": delta_h,
                    "match_confidence": 0.99,
                }
            )
            continue

        # Fallback spasial-temporal (<= 200 km, <= 72 jam)
        t1 = _to_dt(ev["event_time_utc"])
        for g in gdacs:
            t2 = _to_dt(g["event_time_utc"])
            delta_h = abs((t1 - t2).total_seconds()) / 3600.0
            if delta_h <= 72.0:
                dist = haversine_km(ev["latitude"], ev["longitude"], g["latitude"], g["longitude"])
                if dist <= 200.0:
                    conf = round(max(0.65, 0.95 - (dist / 400.0) - (delta_h / 240.0)), 3)
                    correlations.append(
                        {
                            "event_uid": g["event_uid"],
                            "weather_id": None,
                            "matched_provider_ids": [g["event_uid"], ev["event_uid"]],
                            "matched_sources": "GDACS+NASA_EONET",
                            "match_type": "CROSS_PROVIDER_SPATIOTEMPORAL",
                            "haversine_km": round(dist, 2),
                            "time_delta_hours": round(delta_h, 2),
                            "match_confidence": conf,
                        }
                    )
                    break

    # 2. GDACS Earthquake <-> USGS Earthquake (jarak <= 50 km & waktu <= 15 menit / 0.25 jam)
    # Indeks USGS per tanggal untuk pencarian O(1) cepat
    usgs_by_day: Dict[str, List[Dict]] = {}
    for u in usgs:
        day_key = _to_dt(u["event_time_utc"]).strftime("%Y-%m-%d")
        usgs_by_day.setdefault(day_key, []).append(u)

    for g in gdacs:
        if g.get("hazard_type") != "Earthquake":
            continue
        tg = _to_dt(g["event_time_utc"])
        cand_days = [
            (tg - timedelta(days=1)).strftime("%Y-%m-%d"),
            tg.strftime("%Y-%m-%d"),
            (tg + timedelta(days=1)).strftime("%Y-%m-%d"),
        ]
        best_match = None
        best_dist = 50.01
        best_delta = 0.26
        for dk in cand_days:
            for u in usgs_by_day.get(dk, []):
                tu = _to_dt(u["event_time_utc"])
                delta_h = abs((tg - tu).total_seconds()) / 3600.0
                if delta_h <= 0.25:
                    dist = haversine_km(g["latitude"], g["longitude"], u["latitude"], u["longitude"])
                    if dist <= 50.0 and dist < best_dist:
                        best_match = u
                        best_dist = dist
                        best_delta = delta_h

        if best_match is not None:
            conf = round(max(0.75, 0.99 - (best_dist / 150.0) - (best_delta / 2.0)), 3)
            correlations.append(
                {
                    "event_uid": best_match["event_uid"],
                    "weather_id": None,
                    "matched_provider_ids": [best_match["event_uid"], g["event_uid"]],
                    "matched_sources": "USGS+GDACS",
                    "match_type": "CROSS_PROVIDER_SEISMIC_DEDUP",
                    "haversine_km": round(best_dist, 2),
                    "time_delta_hours": round(best_delta, 4),
                    "match_confidence": conf,
                }
            )

    return correlations


def correlate_events_with_weather(
    events: List[Dict],
    weather_rows: List[Dict],
    max_distance_km: float = 150.0,
) -> List[Dict]:
    """
    Korelasi spasial-temporal antara kejadian bencana (USGS/GDACS/EONET) dan
    rekaman cuaca harian (Open-Meteo) pada jarak Haversine <= 150 km dan jendela +/- 24 jam.
    Memprioritaskan kondisi cuaca ekstrem atau curah hujan signifikan (>= 20 mm).
    """
    # Indeks weather berdasarkan (location_id, obs_date)
    weather_index: Dict[tuple, Dict] = {}
    for w in weather_rows:
        obs = str(w["obs_date"])[:10]
        weather_index[(w["location_id"], obs)] = w

    correlations: List[Dict] = []
    for ev in events:
        loc_id = ev.get("location_id")
        dist = ev.get("nearest_city_km")
        if loc_id is None or dist is None or dist > max_distance_km:
            continue

        ev_dt = _to_dt(ev["event_time_utc"])
        # Cek jendela +/- 24 jam (hari H, H-1, H+1)
        candidates = []
        for offset in (0, -1, 1):
            d_str = (ev_dt + timedelta(days=offset)).strftime("%Y-%m-%d")
            w = weather_index.get((loc_id, d_str))
            if w and (w.get("is_extreme_weather") or (w.get("precip_mm") or 0.0) >= 20.0):
                candidates.append((abs(offset) * 12.0, w))

        if not candidates:
            continue

        # Pilih cuaca paling ekstrem / terdekat waktunya
        candidates.sort(key=lambda x: (not x[1].get("is_extreme_weather"), x[0], -(x[1].get("precip_mm") or 0.0)))
        delta_h, best_w = candidates[0]
        is_ext = bool(best_w.get("is_extreme_weather"))
        conf = round(
            min(0.98, (0.88 if is_ext else 0.72) - (dist / 600.0) - (delta_h / 200.0)),
            3,
        )
        correlations.append(
            {
                "event_uid": ev["event_uid"],
                "weather_id": best_w["weather_id"],
                "matched_provider_ids": [ev["event_uid"], f"meteo_{best_w['weather_id']}"],
                "matched_sources": f"{ev['source']}+Open-Meteo",
                "match_type": "EXTREME_WEATHER_CORRELATION" if is_ext else "HEAVY_RAIN_CORRELATION",
                "haversine_km": round(float(dist), 2),
                "time_delta_hours": round(float(delta_h), 2),
                "match_confidence": max(conf, 0.5),
            }
        )

    return correlations


def _to_dt(val) -> datetime:
    if isinstance(val, datetime):
        return val
    s = str(val).replace("Z", "+00:00")
    return datetime.fromisoformat(s)
