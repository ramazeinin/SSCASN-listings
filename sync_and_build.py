"""
SSCASN 2026 Daily Sync & ETL Builder (wreq-python + Normalization + Diff Engine)

Fetches https://api-rekrutmen.bkn.go.id/portal/api/spf directly using wreq-python
with Chrome TLS/HTTP2 emulation, validates against a 50% row-count circuit breaker,
normalizes Indonesian regions (supporting multi-province/island units) & degrees
(parenthesis-aware splitting), deduplicates requirement/jobdesc templates, and
writes compact static JSON bundles into ./data/ ready for Cloudflare Pages.

Usage:
  # Production / GitHub Actions (fetches live BKN API via wreq-python):
  python sync_and_build.py

  # Local test against an already-downloaded JSON dump:
  python sync_and_build.py --local-file sscasn_formasi_8060.json
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import os
import re
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

API_URL = "https://api-rekrutmen.bkn.go.id/portal/api/spf"
ORIGIN_URL = "https://sscasn.bkn.go.id"
REFERER_URL = "https://sscasn.bkn.go.id/daftar-formasi/"

DATA_DIR = Path("data")
SEARCH_INDEX_PATH = DATA_DIR / "search_index.json"
DETAILS_LOOKUP_PATH = DATA_DIR / "details_lookup.json"
DIFF_PATH = DATA_DIR / "diff.json"
META_PATH = DATA_DIR / "meta.json"
DEBUG_LOG_PATH = Path("debug_log.txt")

MIN_ABSOLUTE_ROWS = 100
MIN_RATIO_VS_PREVIOUS = 0.50

WIB = timezone(timedelta(hours=7))

# All 38 Indonesian provinces with major cities, regencies, and Polda keywords
PROVINCE_PATTERNS: list[tuple[str, list[str]]] = [
    ("Aceh", ["aceh", "banda aceh", "sabang", "lhokseumawe", "langsa", "subulussalam"]),
    ("Sumatera Utara", ["sumatera utara", "sumut", "medan", "binjai", "pematangsiantar", "tebing tinggi", "tanjungbalai", "sibolga", "padangsidimpuan", "gunungsitoli", "deli serdang", "karo", "langkat", "asahan", "simalungun", "nias", "tapanuli", "mandailing"]),
    ("Sumatera Barat", ["sumatera barat", "sumbar", "padang", "bukittinggi", "payakumbuh", "pariaman", "solok", "sawahlunto", "agam", "pasaman", "mentawai", "pesisir selatan"]),
    ("Riau", ["riau", "pekanbaru", "dumai", "bengkalis", "indragiri", "kampar", "pelalawan", "rokan", "siak", "kuantan"]),
    ("Kepulauan Riau", ["kepulauan riau", "kepri", "batam", "tanjungpinang", "tanjung pinang", "bintan", "karimun", "natuna", "lingga", "anambas"]),
    ("Jambi", ["jambi", "sungai penuh", "batanghari", "bungo", "kerinci", "merangin", "muaro jambi", "sarolangun", "tanjung jabung", "tebo"]),
    ("Sumatera Selatan", ["sumatera selatan", "sumsel", "palembang", "lubuklinggau", "pagar alam", "prabumulih", "banyuasin", "lahat", "muara enim", "musi", "ogan"]),
    ("Bangka Belitung", ["bangka belitung", "bangka", "belitung", "pangkalpinang", "pangkal pinang"]),
    ("Bengkulu", ["bengkulu", "kaur", "kepahiang", "lebong", "mukomuko", "rejang lebong", "seluma"]),
    ("Lampung", ["lampung", "bandar lampung", "metro", "mesuji", "pesawaran", "pringsewu", "tanggamus", "tulang bawang", "way kanan"]),
    ("DKI Jakarta", ["dki jakarta", "jakarta", "kepulauan seribu", "metro jaya"]),
    ("Banten", ["banten", "serang", "cilegon", "tangerang", "lebak", "pandeglang"]),
    ("Jawa Barat", ["jawa barat", "jabar", "bandung", "bekasi", "bogor", "depok", "cimahi", "cirebon", "sukabumi", "tasikmalaya", "banjar", "cianjur", "garut", "indramayu", "karawang", "kuningan", "majalengka", "pangandaran", "purwakarta", "subang", "sumedang", "ciamis"]),
    ("Jawa Tengah", ["jawa tengah", "jateng", "semarang", "surakarta", "solo", "salatiga", "magelang", "pekalongan", "tegal", "banyumas", "batang", "blora", "boyolali", "brebes", "cilacap", "demak", "grobogan", "jepara", "karanganyar", "kebumen", "kendal", "klaten", "kudus", "pati", "pemalang", "purbalingga", "purworejo", "rembang", "sragen", "sukoharjo", "temanggung", "wonogiri", "wonosobo", "banjarnegara"]),
    ("DI Yogyakarta", ["di yogyakarta", "yogyakarta", "jogja", "diy", "bantul", "gunungkidul", "kulon progo", "sleman"]),
    ("Jawa Timur", ["jawa timur", "jatim", "surabaya", "malang", "batu", "blitar", "kediri", "madiun", "mojokerto", "pasuruan", "probolinggo", "bangkalan", "banyuwangi", "bojonegoro", "bondowoso", "gresik", "jember", "jombang", "lamongan", "lumajang", "magetan", "nganjuk", "ngawi", "pacitan", "pamekasan", "ponorogo", "sampang", "sidoarjo", "situbondo", "sumenep", "trenggalek", "tuban", "tulungagung"]),
    ("Bali", ["bali", "denpasar", "badung", "bangli", "buleleng", "gianyar", "jembrana", "karangasem", "klungkung", "tabanan"]),
    ("Nusa Tenggara Barat", ["nusa tenggara barat", "ntb", "mataram", "bima", "dompu", "lombok", "sumbawa"]),
    ("Nusa Tenggara Timur", ["nusa tenggara timur", "ntt", "kupang", "alor", "belu", "ende", "flores", "lembata", "manggarai", "ngada", "rote", "sabu", "sikka", "sumba", "timor tengah"]),
    ("Kalimantan Barat", ["kalimantan barat", "kalbar", "pontianak", "singkawang", "bengkayang", "kapuas hulu", "kayong", "ketapang", "kubu raya", "landak", "melawi", "mempawah", "sambas", "sanggau", "sekadau", "sintang"]),
    ("Kalimantan Tengah", ["kalimantan tengah", "kalteng", "palangka raya", "palangkaraya", "barito", "gunung mas", "kapuas", "katingan", "kotawaringin", "lamandau", "murung raya", "pulang pisau", "seruyan", "sukamara"]),
    ("Kalimantan Selatan", ["kalimantan selatan", "kalsel", "banjarmasin", "banjarbaru", "balangan", "hulu sungai", "kotabaru", "tabalong", "tanah bumbu", "tanah laut", "tapin"]),
    ("Kalimantan Timur", ["kalimantan timur", "kaltim", "samarinda", "balikpapan", "bontang", "berau", "kutai", "mahakam ulu", "paser", "penajam"]),
    ("Kalimantan Utara", ["kalimantan utara", "kaltara", "tarakan", "bulungan", "malinau", "nunukan", "tana tidung"]),
    ("Sulawesi Utara", ["sulawesi utara", "sulut", "manado", "bitung", "kotamobagu", "tomohon", "bolaang", "minahasa", "sangihe", "sitaro", "talaud"]),
    ("Gorontalo", ["gorontalo", "boalemo", "bone bolango", "pohuwato"]),
    ("Sulawesi Tengah", ["sulawesi tengah", "sulteng", "palu", "banggai", "buol", "donggala", "morowali", "parigi", "poso", "sigi", "tojo una", "tolitoli"]),
    ("Sulawesi Barat", ["sulawesi barat", "sulbar", "mamuju", "majene", "mamasa", "pasangkayu", "polewali"]),
    ("Sulawesi Selatan", ["sulawesi selatan", "sulsel", "makassar", "palopo", "parepare", "bantaeng", "barru", "bone", "bulukumba", "enrekang", "gowa", "jeneponto", "selayar", "luwu", "maros", "pangkajene", "pinrang", "sidenreng", "sinjai", "soppeng", "takalar", "tana toraja", "toraja utara", "wajo"]),
    ("Sulawesi Tenggara", ["sulawesi tenggara", "sultra", "kendari", "baubau", "bau-bau", "bombana", "buton", "kolaka", "konawe", "muna", "wakatobi"]),
    ("Maluku", ["maluku", "ambon", "tual", "buru", "aru", "seram", "tanimbar"]),
    ("Maluku Utara", ["maluku utara", "malut", "ternate", "tidore", "halmahera", "morotai", "sula", "taliabu"]),
    ("Papua Barat Daya", ["papua barat daya", "sorong", "raja ampat", "maybrat", "tambrauw"]),
    ("Papua Barat", ["papua barat", "manokwari", "fakfak", "kaimana", "bintuni", "wondama"]),
    ("Papua Tengah", ["papua tengah", "nabire", "mimika", "timika", "deiyai", "dogiyai", "intan jaya", "paniai", "puncak"]),
    ("Papua Pegunungan", ["papua pegunungan", "jayawijaya", "wamena", "lanny jaya", "nduga", "tolikara", "yahukimo", "yalimo"]),
    ("Papua Selatan", ["papua selatan", "merauke", "asmat", "boven digoel", "mappi"]),
    ("Papua", ["papua", "jayapura", "biak", "keerom", "mamberamo", "sarmi", "supiori", "waropen", "yapen"]),
]

# Macro island/regional groups for multi-province units (e.g. Kemenhut Wilayah / BPK Regional)
MACRO_REGION_GROUPS: dict[str, list[str]] = {
    "sumatera": [
        "Aceh", "Sumatera Utara", "Sumatera Barat", "Riau", "Kepulauan Riau",
        "Jambi", "Sumatera Selatan", "Bangka Belitung", "Bengkulu", "Lampung",
    ],
    "jawa": [
        "DKI Jakarta", "Banten", "Jawa Barat", "Jawa Tengah", "DI Yogyakarta", "Jawa Timur",
    ],
    "bali": ["Bali"],
    "nusa tenggara": ["Nusa Tenggara Barat", "Nusa Tenggara Timur"],
    "kalimantan": [
        "Kalimantan Barat", "Kalimantan Tengah", "Kalimantan Selatan",
        "Kalimantan Timur", "Kalimantan Utara",
    ],
    "sulawesi": [
        "Sulawesi Utara", "Gorontalo", "Sulawesi Tengah",
        "Sulawesi Barat", "Sulawesi Selatan", "Sulawesi Tenggara",
    ],
    "maluku": ["Maluku", "Maluku Utara"],
    "papua": [
        "Papua", "Papua Barat", "Papua Barat Daya",
        "Papua Tengah", "Papua Pegunungan", "Papua Selatan",
    ],
}

# Precompile province regexes longest-keyword-first so "papua barat daya" beats "papua barat" beats "papua"
_COMPILED_PROVINCE_RULES: list[tuple[str, re.Pattern[str]]] = []
for _prov, _kws in PROVINCE_PATTERNS:
    for _kw in _kws:
        _COMPILED_PROVINCE_RULES.append(
            (_prov, re.compile(rf"(?<![a-z]){re.escape(_kw)}(?![a-z])"))
        )
_COMPILED_PROVINCE_RULES.sort(key=lambda item: -len(item[1].pattern))

_MACRO_HEADER_RE = re.compile(r"\b(?:wilayah|regional)\b", re.IGNORECASE)
_MACRO_TOKEN_RES: list[tuple[str, re.Pattern[str]]] = [
    (
        name,
        re.compile(
            rf"(?<![a-z]){re.escape(name)}(?![a-z])(?!\s+(?:utara|selatan|barat|timur|tengah|pegunungan))",
            re.IGNORECASE,
        ),
    )
    for name in sorted(MACRO_REGION_GROUPS.keys(), key=len, reverse=True)
]


class DebugLogger:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.lines: list[str] = []

    def log(self, msg: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        line = f"[{ts}] {msg}"
        self.lines.append(line)
        print(line, flush=True)

    def save(self) -> None:
        self.path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")


def unwrap_records(payload: Any, logger: DebugLogger) -> list[dict]:
    """Handle either a raw JSON array or a nested API envelope like {data: [...]}."""
    if isinstance(payload, list):
        logger.log(f"API response is a direct JSON list ({len(payload)} items).")
        return payload

    if isinstance(payload, dict):
        logger.log(f"API response top-level keys: {list(payload.keys())}")
        for key in ("data", "items", "result", "results", "formasi"):
            val = payload.get(key)
            if isinstance(val, list) and len(val) > 0:
                logger.log(f"Unwrapped list from payload['{key}'] ({len(val)} items).")
                return val
            if isinstance(val, dict):
                for subk, subv in val.items():
                    if isinstance(subv, list) and len(subv) > 0:
                        logger.log(f"Unwrapped list from payload['{key}']['{subk}'] ({len(subv)} items).")
                        return subv
        lists = [(k, v) for k, v in payload.items() if isinstance(v, list) and v and isinstance(v[0], dict)]
        if lists:
            k, v = max(lists, key=lambda kv: len(kv[1]))
            logger.log(f"Unwrapped largest list from payload['{k}'] ({len(v)} items).")
            return v

    raise ValueError(f"Could not locate formation list in API payload (type={type(payload).__name__}).")


async def fetch_via_wreq(logger: DebugLogger) -> list[dict]:
    """Fetch SSCASN formation JSON directly using wreq-python with browser TLS emulation."""
    from wreq import Client, Emulation

    emulation = None
    for name in ("Chrome134", "Chrome133", "Chrome131", "Chrome130", "Chrome128", "Chrome126"):
        if hasattr(Emulation, name):
            emulation = getattr(Emulation, name)
            logger.log(f"Using wreq TLS/HTTP2 profile: Emulation.{name}")
            break

    headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8,en;q=0.7",
        "Origin": ORIGIN_URL,
        "Referer": REFERER_URL,
    }

    last_err: Exception | None = None
    for attempt in range(1, 4):
        try:
            t0 = time.time()
            client = Client(emulation=emulation) if emulation is not None else Client()
            logger.log(f"Attempt #{attempt}: GET {API_URL}")
            resp = await client.get(API_URL, headers=headers)
            status = resp.status
            body = bytes(await resp.bytes())
            elapsed = round(time.time() - t0, 2)
            logger.log(
                f"Response: status={status}, size={len(body)/1024:.1f} KB, elapsed={elapsed}s"
            )
            if status != 200:
                snippet = body[:300].decode("utf-8", errors="replace")
                raise RuntimeError(f"HTTP {status}: {snippet}")

            payload = json.loads(body.decode("utf-8"))
            return unwrap_records(payload, logger)
        except Exception as exc:
            last_err = exc
            logger.log(f"Attempt #{attempt} failed: {type(exc).__name__}: {exc}")
            if attempt < 3:
                wait_s = attempt * 4
                logger.log(f"Retrying in {wait_s}s...")
                await asyncio.sleep(wait_s)

    raise RuntimeError(f"All wreq-python attempts failed: {last_err}")


def clean_text(val: Any) -> str:
    """Normalize whitespace (tabs, repeated spaces, leading/trailing spaces)."""
    if val is None:
        return ""
    s = str(val).replace("\r\n", "\n").replace("\r", "\n")
    s = re.sub(r"\t+", " — ", s)
    s = re.sub(r"[ ]{2,}", " ", s)
    return s.strip()


def detect_regions(lokasi: str) -> list[str]:
    """
    Map raw lokasi_formasi strings to one or more Indonesian provinces, or ['Pusat / Nasional'].

    Handles multi-province / island-level units (e.g. Kemenhut 'Wilayah Jawa, Bali, dan Nusa Tenggara',
    'Wilayah Maluku dan Papua', 'Wilayah Kalimantan', or BPK 'Regional Jawa') by expanding them to
    every province they cover instead of collapsing them into a single province.
    """
    if not lokasi:
        return ["Pusat / Nasional"]

    # 1. Check macro island/regional phrases first (e.g. "Wilayah Maluku dan Papua", "Regional Jawa")
    macro_matches: list[str] = []
    for seg in lokasi.split("|"):
        seg_clean = seg.strip()
        if not _MACRO_HEADER_RE.search(seg_clean):
            continue
        seg_low = f" {seg_clean.lower()} "
        for macro_name, pattern in _MACRO_TOKEN_RES:
            if pattern.search(seg_low):
                for prov in MACRO_REGION_GROUPS[macro_name]:
                    if prov not in macro_matches:
                        macro_matches.append(prov)
    if macro_matches:
        return macro_matches

    # 2. Otherwise match specific province / city / regency keywords, masking matched spans
    #    so longer names ("papua barat", "jawa timur", "sumatera utara") aren't re-matched by shorter roots.
    masked = f" {lokasi.lower()} "
    matched: list[str] = []
    for prov, pattern in _COMPILED_PROVINCE_RULES:
        if pattern.search(masked):
            if prov not in matched:
                matched.append(prov)
            masked = pattern.sub(" ", masked)

    return matched if matched else ["Pusat / Nasional"]


def clean_unit_display(lokasi: str) -> str:
    """Shorten 3-level ministry breadcrumbs to a scannable unit/regency label."""
    if not lokasi:
        return ""
    parts = [p.strip() for p in lokasi.split("|") if p.strip()]
    if len(parts) >= 2:
        return f"{parts[-2]} — {parts[-1]}" if len(parts[-1]) < 35 else parts[-1]
    return parts[0]


def parse_degrees(nama_pendidikan: Any) -> list[str]:
    """
    Split nama_pendidikan on '|' or '/' ONLY outside parentheses so majors like
    'S-1 SYAR’IYAH (AHWAL SYAKHSIYAH / JINAYAH / SIYASAH SYAR’IYAH / MUAMALAH)'
    remain intact instead of breaking into unbalanced fragments.
    """
    if not nama_pendidikan:
        return []
    text = str(nama_pendidikan)
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    for ch in text:
        if ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch in ("|", "/") and depth == 0:
            token = re.sub(r"\s+", " ", "".join(buf)).strip()
            if token:
                parts.append(token)
            buf = []
        else:
            buf.append(ch)
    tail = re.sub(r"\s+", " ", "".join(buf)).strip()
    if tail:
        parts.append(tail)
    # Deduplicate while preserving order
    return list(dict.fromkeys(parts))


def load_previous_snapshot() -> tuple[int, dict[str, dict]]:
    """Read previous row count and id -> {jumlah, instansi, nama_jabatan, lokasi} map for circuit breaker & diff."""
    prev_count = 0
    if META_PATH.exists():
        try:
            meta = json.loads(META_PATH.read_text(encoding="utf-8"))
            prev_count = int(meta.get("total_rows") or 0)
        except Exception:
            pass

    prev_map: dict[str, dict] = {}
    if SEARCH_INDEX_PATH.exists():
        try:
            idx = json.loads(SEARCH_INDEX_PATH.read_text(encoding="utf-8"))
            dicts = idx.get("dicts", {})
            insts = dicts.get("inst", [])
            jabs = dicts.get("jab", [])
            loks = dicts.get("lok", [])
            for row in idx.get("rows", []):
                # Schema: [id, ev, inst, jp, jf, jab, grp, reg_ids, lok, unit, jumlah, ...]
                prev_map[row[0]] = {
                    "instansi": insts[row[2]] if row[2] < len(insts) else "",
                    "nama_jabatan": jabs[row[5]] if row[5] < len(jabs) else "",
                    "lokasi": loks[row[8]] if row[8] < len(loks) else "",
                    "jumlah": int(row[10] or 0),
                }
        except Exception:
            pass

    return prev_count, prev_map


def build_artifacts(records: list[dict], source_label: str, logger: DebugLogger) -> None:
    prev_count, prev_map = load_previous_snapshot()
    new_count = len(records)

    # 1. Circuit-breaker validation
    if new_count < MIN_ABSOLUTE_ROWS:
        raise RuntimeError(
            f"Circuit breaker tripped: only {new_count} rows returned (minimum {MIN_ABSOLUTE_ROWS})."
        )
    if prev_count > 0 and new_count < int(prev_count * MIN_RATIO_VS_PREVIOUS):
        raise RuntimeError(
            f"Circuit breaker tripped: row count dropped from {prev_count} to {new_count} "
            f"(< {int(MIN_RATIO_VS_PREVIOUS*100)}% threshold). Aborting publish to protect live data."
        )

    # 2. Build dictionary tables
    ev_set, inst_set, jp_set, jf_set, jab_set, grp_set, reg_set, lok_set, unit_set, maj_set = (
        set(), set(), set(), set(), set(), set(), set(), set(), set(), set()
    )

    parsed_rows = []
    for r in records:
        ev = clean_text(r.get("nama_event"))
        inst = clean_text(r.get("instansi"))
        jp = clean_text(r.get("jenis_pengadaan"))
        jf = clean_text(r.get("jenis_formasi"))
        jab = clean_text(r.get("nama_jabatan"))
        grp = clean_text(r.get("group_pendidikan"))
        lok = clean_text(r.get("lokasi_formasi"))
        regs = detect_regions(lok)
        unit = clean_unit_display(lok)
        majors = parse_degrees(r.get("nama_pendidikan"))
        elig_mode = 0 if majors else 1  # 0 = degree-gated, 1 = subject/linearitas (e.g. PPPK Guru)

        ev_set.add(ev)
        inst_set.add(inst)
        jp_set.add(jp)
        jf_set.add(jf)
        jab_set.add(jab)
        grp_set.add(grp)
        reg_set.update(regs)
        lok_set.add(lok)
        unit_set.add(unit)
        maj_set.update(majors)

        parsed_rows.append((r, ev, inst, jp, jf, jab, grp, regs, lok, unit, majors, elig_mode))

    def to_dict_table(s: set[str]) -> tuple[list[str], dict[str, int]]:
        arr = sorted(s)
        return arr, {v: i for i, v in enumerate(arr)}

    ev_list, ev_map = to_dict_table(ev_set)
    inst_list, inst_map = to_dict_table(inst_set)
    jp_list, jp_map = to_dict_table(jp_set)
    jf_list, jf_map = to_dict_table(jf_set)
    jab_list, jab_map = to_dict_table(jab_set)
    grp_list, grp_map = to_dict_table(grp_set)
    reg_list, reg_map = to_dict_table(reg_set)
    lok_list, lok_map = to_dict_table(lok_set)
    unit_list, unit_map = to_dict_table(unit_set)
    maj_list, maj_map = to_dict_table(maj_set)

    # 3. Build compact search rows & deduplicated details lookup
    compact_rows = []
    req_list: list[Any] = []
    req_map: dict[str, int] = {}
    jd_list: list[str] = []
    jd_map: dict[str, int] = {}
    detail_refs: dict[str, list[int]] = {}

    curr_map: dict[str, dict] = {}
    total_quota = 0
    region_counts: Counter[str] = Counter()
    inst_counts: Counter[str] = Counter()
    single_prov_rows = 0
    multi_reg_rows = 0
    pusat_rows = 0

    for r, ev, inst, jp, jf, jab, grp, regs, lok, unit, majors, elig_mode in parsed_rows:
        rid = str(r.get("id") or "")
        jumlah = int(r.get("jumlah") or 0)
        sal_min = int(r.get("penghasilan_min") or 0)
        sal_max = int(r.get("penghasilan_max") or 0)
        u_min = int(r.get("usia_min") or 0)
        u_max = int(r.get("usia_max") or 0)
        # Tri-state disability: 2 = dedicated disability track, 1 = general disability-eligible, 0 = not specified/no
        if jf == "PENYANDANG DISABILITAS":
            dis_flag = 2
        elif str(r.get("is_disabilitas")) == "1":
            dis_flag = 1
        else:
            dis_flag = 0
        str_flag = 1 if str(r.get("is_butuh_str")) == "1" else 0
        reg_ids = [reg_map[rg] for rg in regs]
        maj_ids = [maj_map[m] for m in majors]

        compact_rows.append([
            rid,
            ev_map[ev],
            inst_map[inst],
            jp_map[jp],
            jf_map[jf],
            jab_map[jab],
            grp_map[grp],
            reg_ids,
            lok_map[lok],
            unit_map[unit],
            jumlah,
            sal_min,
            sal_max,
            u_min,
            u_max,
            dis_flag,
            str_flag,
            elig_mode,
            maj_ids,
        ])

        req_val = r.get("persyaratan")
        req_key = json.dumps(req_val, ensure_ascii=False, sort_keys=True)
        if req_key not in req_map:
            req_map[req_key] = len(req_list)
            req_list.append(req_val)

        jd_val = clean_text(r.get("jobdesc"))
        if jd_val not in jd_map:
            jd_map[jd_val] = len(jd_list)
            jd_list.append(jd_val)

        detail_refs[rid] = [req_map[req_key], jd_map[jd_val]]
        curr_map[rid] = {
            "instansi": inst,
            "nama_jabatan": jab,
            "lokasi": lok,
            "jumlah": jumlah,
        }
        total_quota += jumlah
        for rg in regs:
            region_counts[rg] += 1
        if regs == ["Pusat / Nasional"]:
            pusat_rows += 1
        elif len(regs) == 1:
            single_prov_rows += 1
        else:
            multi_reg_rows += 1
        inst_counts[inst] += 1

    now_utc = datetime.now(timezone.utc)
    now_wib = now_utc.astimezone(WIB)

    # 4. Compute daily diff
    if prev_map:
        added_ids = [rid for rid in curr_map if rid not in prev_map]
        removed_ids = [rid for rid in prev_map if rid not in curr_map]
        quota_changed = [
            {
                "id": rid,
                "instansi": curr_map[rid]["instansi"],
                "nama_jabatan": curr_map[rid]["nama_jabatan"],
                "lokasi": curr_map[rid]["lokasi"],
                "old_jumlah": prev_map[rid]["jumlah"],
                "new_jumlah": curr_map[rid]["jumlah"],
            }
            for rid in curr_map
            if rid in prev_map and curr_map[rid]["jumlah"] != prev_map[rid]["jumlah"]
        ]
    else:
        added_ids = []
        removed_ids = []
        quota_changed = []

    diff_obj = {
        "updated_at_utc": now_utc.isoformat(),
        "updated_at_wib": now_wib.strftime("%Y-%m-%d %H:%M WIB"),
        "is_initial_snapshot": not bool(prev_map),
        "previous_rows": prev_count,
        "current_rows": new_count,
        "added_count": len(added_ids),
        "removed_count": len(removed_ids),
        "quota_changed_count": len(quota_changed),
        "added_sample": [
            {"id": rid, **curr_map[rid]} for rid in added_ids[:50]
        ],
        "quota_changed_sample": quota_changed[:50],
    }

    search_index_obj = {
        "version": 2,
        "updated_at_wib": now_wib.strftime("%Y-%m-%d %H:%M WIB"),
        "fields": [
            "id", "ev", "inst", "jp", "jf", "jab", "grp", "reg", "lok", "unit",
            "jumlah", "sal_min", "sal_max", "u_min", "u_max", "dis", "str", "elig_mode", "maj"
        ],
        "dicts": {
            "ev": ev_list,
            "inst": inst_list,
            "jp": jp_list,
            "jf": jf_list,
            "jab": jab_list,
            "grp": grp_list,
            "reg": reg_list,
            "lok": lok_list,
            "unit": unit_list,
            "maj": maj_list,
        },
        "rows": compact_rows,
    }

    details_lookup_obj = {
        "version": 1,
        "req": req_list,
        "jd": jd_list,
        "refs": detail_refs,
    }

    # 5. Write files atomically into ./data/
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    idx_bytes = json.dumps(search_index_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    det_bytes = json.dumps(details_lookup_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    diff_bytes = json.dumps(diff_obj, ensure_ascii=False, indent=2).encode("utf-8")

    SEARCH_INDEX_PATH.write_bytes(idx_bytes)
    DETAILS_LOOKUP_PATH.write_bytes(det_bytes)
    DIFF_PATH.write_bytes(diff_bytes)

    idx_gz_kb = len(gzip.compress(idx_bytes, compresslevel=9)) / 1024
    det_gz_kb = len(gzip.compress(det_bytes, compresslevel=9)) / 1024

    meta_obj = {
        "updated_at_utc": now_utc.isoformat(),
        "updated_at_wib": now_wib.strftime("%Y-%m-%d %H:%M WIB"),
        "source": source_label,
        "schema_version": 2,
        "total_rows": new_count,
        "total_quota": total_quota,
        "unique_instansi": len(inst_list),
        "unique_degrees": len(maj_list),
        "unique_regions": len(reg_list),
        "single_province_rows": single_prov_rows,
        "multi_region_rows": multi_reg_rows,
        "pusat_nasional_rows": pusat_rows,
        "unique_req_templates": len(req_list),
        "unique_jobdescs": len(jd_list),
        "search_index_raw_kb": round(len(idx_bytes) / 1024, 1),
        "search_index_gz_kb": round(idx_gz_kb, 1),
        "details_lookup_raw_kb": round(len(det_bytes) / 1024, 1),
        "details_lookup_gz_kb": round(det_gz_kb, 1),
        "top_regions": region_counts.most_common(10),
        "instansi_counts": inst_counts.most_common(),
    }
    META_PATH.write_text(json.dumps(meta_obj, ensure_ascii=False, indent=2), encoding="utf-8")

    logger.log(
        f"ETL COMPLETE: {new_count} rows | quota={total_quota} | regions={len(reg_list)} "
        f"({single_prov_rows} single-province, {multi_reg_rows} multi-region, {pusat_rows} Pusat/Nasional)"
    )
    logger.log(
        f"Bundle sizes: search_index={len(idx_bytes)/1024:.1f} KB ({idx_gz_kb:.1f} KB gz) | "
        f"details_lookup={len(det_bytes)/1024:.1f} KB ({det_gz_kb:.1f} KB gz) | "
        f"total_gz={idx_gz_kb + det_gz_kb:.1f} KB"
    )
    logger.log(
        f"Diff vs previous ({prev_count} rows): +{len(added_ids)} added, "
        f"-{len(removed_ids)} removed, ~{len(quota_changed)} quota changed"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="SSCASN Daily Sync & ETL Builder")
    parser.add_argument("--local-file", type=str, default=None, help="Build from a local JSON file instead of fetching live API")
    args = parser.parse_args()

    logger = DebugLogger(DEBUG_LOG_PATH)
    t0 = time.time()
    logger.log("=== SSCASN Daily Sync & ETL Run (wreq-python) ===")
    logger.log(f"GitHub Actions: {os.getenv('GITHUB_ACTIONS', 'false')}")

    try:
        if args.local_file:
            p = Path(args.local_file)
            logger.log(f"Loading local JSON: {p}")
            payload = json.loads(p.read_text(encoding="utf-8"))
            records = unwrap_records(payload, logger)
            source_label = f"local:{p.name}"
        else:
            records = asyncio.run(fetch_via_wreq(logger))
            source_label = API_URL

        build_artifacts(records, source_label, logger)
        logger.log(f"SUCCESS in {time.time() - t0:.2f}s")
        logger.save()
        return 0
    except Exception as exc:
        logger.log(f"FAILED: {type(exc).__name__}: {exc}")
        logger.save()
        return 1


if __name__ == "__main__":
    sys.exit(main())
