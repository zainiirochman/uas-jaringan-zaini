"""
Modul Pengunduh & Pengelola Snapshot Data Real 2 Tahun (1 Jan 2024 - 31 Des 2025)
dari 4 API Publik Terbuka:
  1. USGS Earthquake Catalog FDSNWS API (GeoJSON)
  2. Open-Meteo Historical Weather Archive API (CSV, 10 Kota Indonesia)
  3. GDACS Multi-Hazard Alert API (GeoJSON + HTML Narrative)
  4. NASA EONET v3 Natural Event Tracker API (JSON)

Mendukung Live API Mode (fetch real-time) & Snapshot Replay Mode (deterministik untuk benchmark).
"""
import csv
import io
import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Tuple

import requests

from src.locations import MONITORED_CITIES

SNAPSHOT_DIR = os.getenv("SNAPSHOT_DIR", "/app/data/snapshots")
HEADERS = {"User-Agent": "UNESA-S2IF-KBJ-DisasterAggregator/1.0"}

# Bounding Box Wilayah Indonesia
IDN_MIN_LAT, IDN_MAX_LAT = -11.0, 6.0
IDN_MIN_LON, IDN_MAX_LON = 95.0, 141.0


def ensure_snapshot_dir() -> str:
    os.makedirs(SNAPSHOT_DIR, exist_ok=True)
    return SNAPSHOT_DIR


def _get_json(url: str, params: dict = None, timeout: int = 30, retries: int = 3) -> dict:
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            last_err = exc
            time.sleep(min(2 * attempt, 5))
    raise RuntimeError(f"Gagal mengambil JSON dari {url}: {last_err}")


def _get_text(url: str, params: dict = None, timeout: int = 30, retries: int = 3) -> str:
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            return resp.text
        except Exception as exc:
            last_err = exc
            time.sleep(min(2 * attempt, 5))
    raise RuntimeError(f"Gagal mengambil teks dari {url}: {last_err}")


# ---------------------------------------------------------------------------
# 1. USGS Earthquake Catalog (GeoJSON 3D)
# ---------------------------------------------------------------------------
def fetch_usgs_live(start_date: str, end_date: str, min_mag: float = 4.0) -> List[Dict]:
    url = "https://earthquake.usgs.gov/fdsnws/event/1/query"
    params = {
        "format": "geojson",
        "starttime": start_date,
        "endtime": end_date,
        "minlatitude": IDN_MIN_LAT,
        "maxlatitude": IDN_MAX_LAT,
        "minlongitude": IDN_MIN_LON,
        "maxlongitude": IDN_MAX_LON,
        "minmagnitude": min_mag,
        "orderby": "time-asc",
    }
    data = _get_json(url, params=params, timeout=45)
    return data.get("features", [])


def download_usgs_2year_snapshot() -> int:
    ensure_snapshot_dir()
    out_path = os.path.join(SNAPSHOT_DIR, "usgs_2024_2025.json")
    all_features: List[Dict] = []
    # Ambil per semester agar respons cepat dan bebas batas 20.000
    windows = [
        ("2024-01-01", "2024-06-30"),
        ("2024-07-01", "2024-12-31"),
        ("2025-01-01", "2025-06-30"),
        ("2025-07-01", "2025-12-31"),
    ]
    seen_ids = set()
    for s, e in windows:
        feats = fetch_usgs_live(s, f"{e}T23:59:59")
        for f in feats:
            fid = f.get("id")
            if fid and fid not in seen_ids:
                seen_ids.add(fid)
                all_features.append(f)
    with open(out_path, "w", encoding="utf-8") as fp:
        json.dump({"type": "FeatureCollection", "features": all_features}, fp)
    return len(all_features)


# ---------------------------------------------------------------------------
# 2. Open-Meteo Historical Weather Archive (CSV Time-Series)
# ---------------------------------------------------------------------------
def fetch_openmeteo_csv_live(city: Dict, start_date: str, end_date: str) -> str:
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max,weather_code",
        "timezone": "Asia/Jakarta",
        "format": "csv",
    }
    return _get_text(url, params=params, timeout=30)


def parse_openmeteo_csv(csv_text: str, city_name: str) -> List[Dict]:
    """Mem-parsing format CSV Open-Meteo (melewati blok header metadata awal)."""
    lines = [ln.strip() for ln in csv_text.splitlines() if ln.strip()]
    header_idx = None
    for idx, ln in enumerate(lines):
        if ln.startswith("time,"):
            header_idx = idx
            break
    if header_idx is None:
        return []

    reader = csv.DictReader(io.StringIO("\n".join(lines[header_idx:])))
    rows: List[Dict] = []
    for row in reader:
        # Normalisasi nama kolom (Open-Meteo menyertakan satuan seperti "temperature_2m_max (°C)")
        norm = {}
        for k, v in row.items():
            if not k:
                continue
            base_key = k.split(" (")[0].strip()
            norm[base_key] = v.strip() if isinstance(v, str) else v
        if norm.get("time"):
            norm["city_name"] = city_name
            rows.append(norm)
    return rows


def download_openmeteo_2year_snapshot() -> int:
    ensure_snapshot_dir()
    total_rows = 0
    for city in MONITORED_CITIES:
        cname = city["city_name"]
        csv_text = fetch_openmeteo_csv_live(city, "2024-01-01", "2025-12-31")
        out_path = os.path.join(SNAPSHOT_DIR, f"openmeteo_{cname.lower()}_2024_2025.csv")
        with open(out_path, "w", encoding="utf-8") as fp:
            fp.write(csv_text)
        total_rows += len(parse_openmeteo_csv(csv_text, cname))
        time.sleep(0.25)
    return total_rows


# ---------------------------------------------------------------------------
# 3. GDACS Multi-Hazard Alert System (GeoJSON + HTML Narrative)
# ---------------------------------------------------------------------------
def fetch_gdacs_live(start_date: str, end_date: str) -> List[Dict]:
    url = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"
    params = {
        "eventlist": "EQ,FL,TC,VO,DR,WF",
        "fromDate": start_date,
        "toDate": end_date,
        "alertlevel": "Green;Orange;Red",
        "country": "Indonesia",
    }
    try:
        data = _get_json(url, params=params, timeout=15, retries=1)
        if isinstance(data, dict):
            return data.get("features", [])
        return []
    except Exception as exc:
        print(f"  [GDACS WARN] Window {start_date}..{end_date}: {exc}", flush=True)
        return []


def download_gdacs_2year_snapshot() -> int:
    ensure_snapshot_dir()
    out_path = os.path.join(SNAPSHOT_DIR, "gdacs_2024_2025.json")
    quarters = [
        ("2024-01-01", "2024-03-31"),
        ("2024-04-01", "2024-06-30"),
        ("2024-07-01", "2024-09-30"),
        ("2024-10-01", "2024-12-31"),
        ("2025-01-01", "2025-03-31"),
        ("2025-04-01", "2025-06-30"),
        ("2025-07-01", "2025-09-30"),
        ("2025-10-01", "2025-12-31"),
    ]
    seen = set()
    all_features: List[Dict] = []
    for s, e in quarters:
        feats = fetch_gdacs_live(s, e)
        for f in feats:
            props = f.get("properties", {})
            key = f"{props.get('eventtype')}_{props.get('eventid')}"
            if key not in seen:
                seen.add(key)
                all_features.append(f)
        time.sleep(0.3)
    with open(out_path, "w", encoding="utf-8") as fp:
        json.dump({"type": "FeatureCollection", "features": all_features}, fp)
    return len(all_features)


# ---------------------------------------------------------------------------
# 4. NASA EONET v3 Natural Event Tracker (JSON)
# ---------------------------------------------------------------------------
def fetch_eonet_live(start_date: str, end_date: str) -> List[Dict]:
    url = "https://eonet.gsfc.nasa.gov/api/v3/events"
    params = {
        "status": "all",
        "start": start_date,
        "end": end_date,
        "bbox": f"{IDN_MIN_LON},{IDN_MAX_LAT},{IDN_MAX_LON},{IDN_MIN_LAT}",
    }
    data = _get_json(url, params=params, timeout=30)
    return data.get("events", [])


def download_eonet_2year_snapshot() -> int:
    ensure_snapshot_dir()
    out_path = os.path.join(SNAPSHOT_DIR, "eonet_2024_2025.json")
    events = fetch_eonet_live("2024-01-01", "2025-12-31")
    with open(out_path, "w", encoding="utf-8") as fp:
        json.dump({"events": events}, fp)
    return len(events)


def download_all_snapshots(force: bool = False) -> Dict[str, int]:
    """Mengunduh seluruh dataset nyata 2 tahun (2024-2025) dari 4 API publik."""
    ensure_snapshot_dir()
    summary = {}
    usgs_p = os.path.join(SNAPSHOT_DIR, "usgs_2024_2025.json")
    gdacs_p = os.path.join(SNAPSHOT_DIR, "gdacs_2024_2025.json")
    eonet_p = os.path.join(SNAPSHOT_DIR, "eonet_2024_2025.json")
    meteo_p = os.path.join(SNAPSHOT_DIR, "openmeteo_jakarta_2024_2025.csv")

    if force or not os.path.exists(usgs_p):
        print("[SNAPSHOT] Mengunduh USGS Earthquake GeoJSON (2024-2025)...", flush=True)
        summary["usgs"] = download_usgs_2year_snapshot()
    else:
        with open(usgs_p, encoding="utf-8") as fp:
            summary["usgs"] = len(json.load(fp).get("features", []))

    if force or not os.path.exists(meteo_p):
        print("[SNAPSHOT] Mengunduh Open-Meteo Archive CSV 10 Kota (2024-2025)...", flush=True)
        summary["openmeteo"] = download_openmeteo_2year_snapshot()
    else:
        total = 0
        for c in MONITORED_CITIES:
            p = os.path.join(SNAPSHOT_DIR, f"openmeteo_{c['city_name'].lower()}_2024_2025.csv")
            if os.path.exists(p):
                with open(p, encoding="utf-8") as fp:
                    total += len(parse_openmeteo_csv(fp.read(), c["city_name"]))
        summary["openmeteo"] = total

    if force or not os.path.exists(gdacs_p):
        print("[SNAPSHOT] Mengunduh GDACS Multi-Hazard API (2024-2025)...", flush=True)
        summary["gdacs"] = download_gdacs_2year_snapshot()
    else:
        with open(gdacs_p, encoding="utf-8") as fp:
            summary["gdacs"] = len(json.load(fp).get("features", []))

    if force or not os.path.exists(eonet_p):
        print("[SNAPSHOT] Mengunduh NASA EONET v3 API (2024-2025)...", flush=True)
        summary["eonet"] = download_eonet_2year_snapshot()
    else:
        with open(eonet_p, encoding="utf-8") as fp:
            summary["eonet"] = len(json.load(fp).get("events", []))

    print(f"[SNAPSHOT] Selesai! Ringkasan volume data nyata 2024-2025: {summary}", flush=True)
    return summary


# ---------------------------------------------------------------------------
# Reader Snapshot per Jendela Tanggal (untuk Replay Periodik & Benchmark)
# ---------------------------------------------------------------------------
def _in_range(date_str: str, start_date: str, end_date: str) -> bool:
    if not date_str:
        return False
    d10 = date_str[:10]
    return start_date <= d10 <= end_date


def load_usgs_window(start_date: str, end_date: str, mode: str = "snapshot") -> List[Dict]:
    if mode == "live":
        return fetch_usgs_live(start_date, f"{end_date}T23:59:59")
    path = os.path.join(SNAPSHOT_DIR, "usgs_2024_2025.json")
    if not os.path.exists(path):
        download_usgs_2year_snapshot()
    with open(path, encoding="utf-8") as fp:
        feats = json.load(fp).get("features", [])
    out = []
    for f in feats:
        ms = f.get("properties", {}).get("time")
        if ms is None:
            continue
        dt_iso = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        if _in_range(dt_iso, start_date, end_date):
            out.append(f)
    return out


def load_openmeteo_window(start_date: str, end_date: str, mode: str = "snapshot") -> List[Dict]:
    rows: List[Dict] = []
    for c in MONITORED_CITIES:
        cname = c["city_name"]
        if mode == "live":
            csv_text = fetch_openmeteo_csv_live(c, start_date, end_date)
            rows.extend(parse_openmeteo_csv(csv_text, cname))
        else:
            path = os.path.join(SNAPSHOT_DIR, f"openmeteo_{cname.lower()}_2024_2025.csv")
            if not os.path.exists(path):
                download_openmeteo_2year_snapshot()
            with open(path, encoding="utf-8") as fp:
                parsed = parse_openmeteo_csv(fp.read(), cname)
            rows.extend([r for r in parsed if _in_range(r.get("time", ""), start_date, end_date)])
    return rows


def load_gdacs_window(start_date: str, end_date: str, mode: str = "snapshot") -> List[Dict]:
    if mode == "live":
        return fetch_gdacs_live(start_date, end_date)
    path = os.path.join(SNAPSHOT_DIR, "gdacs_2024_2025.json")
    if not os.path.exists(path):
        download_gdacs_2year_snapshot()
    with open(path, encoding="utf-8") as fp:
        feats = json.load(fp).get("features", [])
    out = []
    for f in feats:
        props = f.get("properties", {})
        fdate = props.get("fromdate") or props.get("todate") or ""
        if _in_range(fdate, start_date, end_date):
            out.append(f)
    return out


def load_eonet_window(start_date: str, end_date: str, mode: str = "snapshot") -> List[Dict]:
    if mode == "live":
        return fetch_eonet_live(start_date, end_date)
    path = os.path.join(SNAPSHOT_DIR, "eonet_2024_2025.json")
    if not os.path.exists(path):
        download_eonet_2year_snapshot()
    with open(path, encoding="utf-8") as fp:
        events = json.load(fp).get("events", [])
    out = []
    for ev in events:
        geoms = ev.get("geometry", [])
        ev_date = geoms[0].get("date", "") if geoms else ""
        if _in_range(ev_date, start_date, end_date):
            out.append(ev)
    return out


def get_24_month_windows() -> List[Tuple[str, str]]:
    """Menghasilkan 24 jendela bulanan dari 2024-01 s.d. 2025-12."""
    import calendar
    windows = []
    for year in (2024, 2025):
        for month in range(1, 13):
            last_day = calendar.monthrange(year, month)[1]
            windows.append((f"{year}-{month:02d}-01", f"{year}-{month:02d}-{last_day:02d}"))
    return windows


if __name__ == "__main__":
    download_all_snapshots(force=False)
