"""
Referensi geospasial 10 kota pemantauan rawan bencana Indonesia,
Gazetteer wilayah/gunung api untuk NER, serta utilitas jarak Haversine.
"""
import math
from typing import Dict, List, Optional, Tuple

MONITORED_CITIES: List[Dict] = [
    {"city_name": "Medan",    "province": "Sumatera Utara",   "island": "Sumatera", "latitude":  3.5952, "longitude":  98.6722},
    {"city_name": "Padang",   "province": "Sumatera Barat",   "island": "Sumatera", "latitude": -0.9471, "longitude": 100.4172},
    {"city_name": "Jakarta",  "province": "DKI Jakarta",      "island": "Jawa",     "latitude": -6.2088, "longitude": 106.8456},
    {"city_name": "Bandung",  "province": "Jawa Barat",       "island": "Jawa",     "latitude": -6.9175, "longitude": 107.6191},
    {"city_name": "Semarang", "province": "Jawa Tengah",      "island": "Jawa",     "latitude": -6.9667, "longitude": 110.4167},
    {"city_name": "Surabaya", "province": "Jawa Timur",       "island": "Jawa",     "latitude": -7.2575, "longitude": 112.7521},
    {"city_name": "Denpasar", "province": "Bali",             "island": "Bali",     "latitude": -8.6705, "longitude": 115.2126},
    {"city_name": "Makassar", "province": "Sulawesi Selatan", "island": "Sulawesi", "latitude": -5.1477, "longitude": 119.4327},
    {"city_name": "Palu",     "province": "Sulawesi Tengah",  "island": "Sulawesi", "latitude": -0.8917, "longitude": 119.8707},
    {"city_name": "Jayapura", "province": "Papua",            "island": "Papua",    "latitude": -2.5337, "longitude": 140.7181},
]

# Gazetteer Indonesia untuk Named-Entity Recognition (NER) berbasis kamus & regex
INDONESIA_GAZETTEER: Dict[str, str] = {
    # Sumatera
    "aceh": "Aceh",
    "banda aceh": "Aceh",
    "sabang": "Aceh",
    "sigli": "Aceh",
    "meulaboh": "Aceh",
    "sinabang": "Aceh",
    "medan": "Medan, Sumatera Utara",
    "nias": "Nias, Sumatera Utara",
    "sibolga": "Sumatera Utara",
    "sinabung": "Gunung Sinabung, Sumatera Utara",
    "padang": "Padang, Sumatera Barat",
    "padangsidimpuan": "Sumatera Utara",
    "bukittinggi": "Sumatera Barat",
    "pariaman": "Sumatera Barat",
    "mentawai": "Kepulauan Mentawai, Sumatera Barat",
    "marapi": "Gunung Marapi, Sumatera Barat",
    "kerinci": "Gunung Kerinci, Jambi",
    "jambi": "Jambi",
    "pekanbaru": "Riau",
    "riau": "Riau",
    "bengkulu": "Bengkulu",
    "palembang": "Sumatera Selatan",
    "pagar alam": "Sumatera Selatan",
    "lampung": "Lampung",
    "bandar lampung": "Lampung",
    "krakatau": "Gunung Krakatau, Selat Sunda",
    "sumatra": "Sumatera",
    "sumatera": "Sumatera",
    # Jawa & Bali
    "banten": "Banten",
    "serang": "Banten",
    "pandeglang": "Banten",
    "jakarta": "DKI Jakarta",
    "bekasi": "Jawa Barat",
    "bogor": "Jawa Barat",
    "bandung": "Bandung, Jawa Barat",
    "sukabumi": "Sukabumi, Jawa Barat",
    "cianjur": "Cianjur, Jawa Barat",
    "garut": "Garut, Jawa Barat",
    "tasikmalaya": "Tasikmalaya, Jawa Barat",
    "pangandaran": "Pangandaran, Jawa Barat",
    "cirebon": "Jawa Barat",
    "semarang": "Semarang, Jawa Tengah",
    "cilacap": "Cilacap, Jawa Tengah",
    "kebumen": "Jawa Tengah",
    "yogyakarta": "DI Yogyakarta",
    "bantul": "DI Yogyakarta",
    "merapi": "Gunung Merapi, DIY/Jawa Tengah",
    "surabaya": "Surabaya, Jawa Timur",
    "malang": "Malang, Jawa Timur",
    "blitar": "Blitar, Jawa Timur",
    "pacitan": "Pacitan, Jawa Timur",
    "lumajang": "Lumajang, Jawa Timur",
    "semeru": "Gunung Semeru, Jawa Timur",
    "banyuwangi": "Banyuwangi, Jawa Timur",
    "tuban": "Tuban, Jawa Timur",
    "bawean": "Pulau Bawean, Jawa Timur",
    "java": "Jawa",
    "jawa": "Jawa",
    "bali": "Bali",
    "denpasar": "Denpasar, Bali",
    "kuta": "Bali",
    "agung": "Gunung Agung, Bali",
    # Nusa Tenggara
    "lombok": "Lombok, NTB",
    "mataram": "Mataram, NTB",
    "rinjani": "Gunung Rinjani, NTB",
    "sumbawa": "Sumbawa, NTB",
    "bima": "Bima, NTB",
    "flores": "Flores, NTT",
    "maumere": "Flores, NTT",
    "ende": "Ende, NTT",
    "lewotobi": "Gunung Lewotobi, NTT",
    "ili lewotolok": "Gunung Ili Lewotolok, NTT",
    "kupang": "Kupang, NTT",
    "timor": "Timor, NTT",
    "alor": "Alor, NTT",
    "sumba": "Sumba, NTT",
    "waingapu": "Sumba, NTT",
    # Kalimantan
    "kalimantan": "Kalimantan",
    "borneo": "Kalimantan",
    "balikpapan": "Kalimantan Timur",
    "samarinda": "Kalimantan Timur",
    "tarakan": "Kalimantan Utara",
    "banjarmasin": "Kalimantan Selatan",
    "pontianak": "Kalimantan Barat",
    # Sulawesi
    "sulawesi": "Sulawesi",
    "makassar": "Makassar, Sulawesi Selatan",
    "mamuju": "Mamuju, Sulawesi Barat",
    "palu": "Palu, Sulawesi Tengah",
    "poso": "Poso, Sulawesi Tengah",
    "luwuk": "Luwuk, Sulawesi Tengah",
    "donggala": "Donggala, Sulawesi Tengah",
    "gorontalo": "Gorontalo",
    "manado": "Manado, Sulawesi Utara",
    "bitung": "Bitung, Sulawesi Utara",
    "tomohon": "Sulawesi Utara",
    "minahasa": "Minahasa, Sulawesi Utara",
    "talaud": "Kepulauan Talaud, Sulawesi Utara",
    "sangihe": "Kepulauan Sangihe, Sulawesi Utara",
    "ruang": "Gunung Ruang, Sulawesi Utara",
    "karangetang": "Gunung Karangetang, Sulawesi Utara",
    "kendari": "Kendari, Sulawesi Tenggara",
    "baubau": "Sulawesi Tenggara",
    # Maluku
    "maluku": "Maluku",
    "molucca": "Laut Maluku",
    "ambon": "Ambon, Maluku",
    "seram": "Pulau Seram, Maluku",
    "banda": "Laut Banda, Maluku",
    "tual": "Tual, Maluku",
    "saumlaki": "Tanimbar, Maluku",
    "tanimbar": "Kepulauan Tanimbar, Maluku",
    "ternate": "Ternate, Maluku Utara",
    "tobelo": "Tobelo, Maluku Utara",
    "halmahera": "Halmahera, Maluku Utara",
    "ibu": "Gunung Ibu, Maluku Utara",
    "dukono": "Gunung Dukono, Maluku Utara",
    "gamalama": "Gunung Gamalama, Maluku Utara",
    # Papua
    "papua": "Papua",
    "jayapura": "Jayapura, Papua",
    "abepura": "Jayapura, Papua",
    "sorong": "Sorong, Papua Barat Daya",
    "manokwari": "Manokwari, Papua Barat",
    "biak": "Biak, Papua",
    "nabire": "Nabire, Papua Tengah",
    "timika": "Timika, Papua Tengah",
    "merauke": "Merauke, Papua Selatan",
    "sarmi": "Sarmi, Papua",
    "wamena": "Wamena, Papua Pegunungan",
}

WMO_WEATHER_MAP: Dict[int, str] = {
    0: "Cerah",
    1: "Sebagian Cerah",
    2: "Berawan Sebagian",
    3: "Mendung",
    45: "Kabut",
    48: "Kabut Beku",
    51: "Gerimis Ringan",
    53: "Gerimis Sedang",
    55: "Gerimis Lebat",
    61: "Hujan Ringan",
    63: "Hujan Sedang",
    65: "Hujan Lebat",
    71: "Presipitasi Ringan",
    80: "Hujan Lokal Ringan",
    81: "Hujan Lokal Sedang",
    82: "Hujan Lokal Sangat Lebat",
    95: "Badai Petir",
    96: "Badai Petir & Hujan Es",
    99: "Badai Petir Ekstrem",
}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Menghitung jarak geodetik (kilometer) antara dua koordinat WGS84."""
    r = 6371.0088
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(max(1.0 - a, 0.0)))


def find_nearest_city(lat: float, lon: float) -> Tuple[str, float]:
    """Mengembalikan nama kota pemantauan terdekat beserta jaraknya (km)."""
    best_city = MONITORED_CITIES[0]["city_name"]
    best_dist = float("inf")
    for c in MONITORED_CITIES:
        d = haversine_km(lat, lon, c["latitude"], c["longitude"])
        if d < best_dist:
            best_dist = d
            best_city = c["city_name"]
    return best_city, round(best_dist, 2)
