"""
Pipeline NLP Sederhana untuk Pengolahan Data Teks Kebencanaan:
  1. Pembersihan HTML (BeautifulSoup) & Normalisasi Teks (case folding, regex, stopwords)
  2. Named-Entity Recognition (NER) Wilayah/Gunung Api Indonesia berbasis Gazetteer & Regex
  3. TF-IDF Keyword Extraction per batch menggunakan scikit-learn
  4. Klasifikasi Skor & Label Urgensi Dampak (LOW / MODERATE / HIGH / CRITICAL)
"""
import re
from typing import Dict, List, Tuple

from bs4 import BeautifulSoup
from sklearn.feature_extraction.text import TfidfVectorizer

from src.locations import INDONESIA_GAZETTEER

STOPWORDS = {
    # English
    "the", "and", "for", "from", "with", "that", "this", "are", "was", "were",
    "has", "have", "had", "not", "but", "into", "over", "near", "about", "after",
    "before", "between", "under", "utc", "gmt", "wib", "km", "of", "in", "on",
    "at", "to", "by", "as", "is", "it", "an", "or", "be", "no", "id",
    # Directional abbreviations in USGS place strings
    "nnw", "nne", "ssw", "sse", "wnw", "wsw", "ene", "ese", "nw", "ne", "sw", "se",
    # Indonesian
    "dan", "yang", "di", "ke", "dari", "pada", "untuk", "dengan", "dalam", "ini",
    "itu", "adalah", "atau", "juga", "akan", "oleh", "sebagai", "terjadi", "wilayah",
}

# Urutkan kunci gazetteer dari yang terpanjang dan pre-compile satu regex gabungan (100x lebih cepat)
_SORTED_GAZETTEER_KEYS = sorted(INDONESIA_GAZETTEER.keys(), key=len, reverse=True)
_GAZETTEER_RE = re.compile(
    r"\b(" + "|".join(re.escape(k) for k in _SORTED_GAZETTEER_KEYS) + r")\b",
    re.IGNORECASE,
)
_USGS_PLACE_RE = re.compile(r"(?:of|near)\s+([A-Za-z][A-Za-z\s\-]{2,40}?)(?:,\s*Indonesia|$)", re.IGNORECASE)
_GDACS_ID_IN_TEXT_RE = re.compile(r"\b(\d{6,8})\b")

IMPACT_LEXICON: Dict[str, float] = {
    "tsunami": 30.0,
    "eruption": 22.0,
    "volcano": 18.0,
    "cyclone": 22.0,
    "typhoon": 22.0,
    "flood": 18.0,
    "banjir": 18.0,
    "landslide": 20.0,
    "longsor": 20.0,
    "wildfire": 16.0,
    "drought": 15.0,
    "red": 25.0,
    "orange": 15.0,
    "severe": 16.0,
    "major": 15.0,
    "extreme": 18.0,
    "evacuation": 18.0,
    "casualties": 25.0,
    "damage": 14.0,
    "earthquake": 8.0,
    "gempa": 8.0,
}


def strip_html_and_clean(raw_text: str) -> str:
    """Menghapus tag HTML, melakukan case folding, dan membersihkan karakter non-alfanumerik."""
    if not raw_text:
        return ""
    if "<" in raw_text and ">" in raw_text:
        text = BeautifulSoup(raw_text, "html.parser").get_text(separator=" ")
    else:
        text = raw_text
    text = text.lower()
    text = re.sub(r"https?://\S+", " ", text)
    text = re.sub(r"[^a-z0-9\s]", " ", text)
    tokens = [tok for tok in text.split() if len(tok) > 1 and tok not in STOPWORDS]
    return " ".join(tokens)


def extract_region_ner(raw_text: str) -> str:
    """
    Mengekstrak entitas lokasi/kota/provinsi/gunung api Indonesia
    menggunakan kombinasi kamus Gazetteer dan pola Regex toponim USGS.
    """
    if not raw_text:
        return "Indonesia (Umum)"

    m_gaz = _GAZETTEER_RE.search(raw_text)
    if m_gaz:
        return INDONESIA_GAZETTEER[m_gaz.group(1).lower()]

    m = _USGS_PLACE_RE.search(raw_text)
    if m:
        candidate = m.group(1).strip().title()
        if candidate and candidate.lower() != "indonesia":
            return f"{candidate}, Indonesia"

    return "Indonesia (Umum)"


def extract_embedded_gdacs_id(text: str) -> str:
    """Mengekstrak referensi numerik ID event GDACS (mis. 'Flood in Indonesia 1103721')."""
    if not text:
        return ""
    m = _GDACS_ID_IN_TEXT_RE.search(text)
    return m.group(1) if m else ""


def extract_tfidf_keywords_batch(clean_texts: List[str], top_k: int = 5) -> List[List[str]]:
    """
    Menghitung bobot TF-IDF pada satu batch dokumen teks bersih dan
    mengembalikan top-K kata kunci dominan untuk setiap dokumen.
    """
    if not clean_texts:
        return []

    non_empty_indices = [i for i, t in enumerate(clean_texts) if t and len(t.split()) >= 1]
    result: List[List[str]] = [[] for _ in clean_texts]
    if not non_empty_indices:
        return result

    corpus = [clean_texts[i] for i in non_empty_indices]
    try:
        vectorizer = TfidfVectorizer(
            max_features=300,
            token_pattern=r"(?u)\b[a-z][a-z0-9]{2,}\b",
            ngram_range=(1, 1),
        )
        tfidf_matrix = vectorizer.fit_transform(corpus)
        feature_names = vectorizer.get_feature_names_out()

        for row_idx, doc_idx in enumerate(non_empty_indices):
            row = tfidf_matrix.getrow(row_idx)
            if row.nnz == 0:
                result[doc_idx] = corpus[row_idx].split()[:top_k]
                continue
            pairs = sorted(
                zip(row.indices, row.data),
                key=lambda x: x[1],
                reverse=True,
            )[:top_k]
            result[doc_idx] = [str(feature_names[col]) for col, _ in pairs]
    except ValueError:
        for doc_idx in non_empty_indices:
            toks = [w for w in clean_texts[doc_idx].split() if not w.isdigit()]
            result[doc_idx] = list(dict.fromkeys(toks))[:top_k]

    return result


def compute_severity(
    hazard_type: str,
    alert_level: str,
    magnitude: float = None,
    clean_text: str = "",
) -> Tuple[float, str]:
    """
    Menghitung skor urgensi dampak (0.0 - 100.0) dan label (LOW/MODERATE/HIGH/CRITICAL)
    dari kombinasi tingkat peringatan, magnitudo seismik, dan leksikon dampak NLP.
    """
    score = 10.0

    al = (alert_level or "green").lower()
    if al == "red":
        score += 45.0
    elif al == "orange":
        score += 28.0
    else:
        score += 8.0

    if magnitude is not None:
        if magnitude >= 6.5:
            score += 42.0
        elif magnitude >= 5.5:
            score += 28.0
        elif magnitude >= 4.8:
            score += 15.0
        elif magnitude >= 4.0:
            score += 6.0

    ht = (hazard_type or "").lower()
    if ht in ("volcano", "cyclone", "severestorms"):
        score += 16.0
    elif ht in ("flood", "floods", "landslide"):
        score += 14.0

    tokens = set((clean_text or "").split())
    lex_bonus = sum(w for tok, w in IMPACT_LEXICON.items() if tok in tokens)
    score += min(lex_bonus, 30.0)

    score = round(min(max(score, 0.0), 100.0), 2)
    if score >= 75.0:
        label = "CRITICAL"
    elif score >= 55.0:
        label = "HIGH"
    elif score >= 35.0:
        label = "MODERATE"
    else:
        label = "LOW"

    return score, label
