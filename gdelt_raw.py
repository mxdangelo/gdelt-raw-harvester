"""
Ingester for the RAW GDELT 2.0 files (the "warehouse door"): it derives volume +
tone WITHOUT going through the DOC API, and therefore WITHOUT any rate limit.
Here we download ready-made static files and filter on OUR OWN machine.

Why the GKG (Global Knowledge Graph): for every article GDELT analyzes, it packs
everything we need into ONE row:
  - the ENTITIES (themes, people, organizations, locations) -> the topic filter;
  - the TONE (field V1.5Tone) -> replaces the DOC API timeline that gets blocked;
  - the document URL -> we hand it to the harvester for full text.

How GDELT 2.0 works: it publishes one file every 15 minutes. The URLs are
PREDICTABLE, so there is NO need to download the huge masterfilelist: we generate
the timestamp grid ourselves (every :00 :15 :30 :45) and build the URLs. Missing
slots (or ones in the future relative to today) return 404 and we skip them.
  EN  ->  http://data.gdeltproject.org/gdeltv2/YYYYMMDDHHMMSS.gkg.csv.zip
  TR  ->  http://data.gdeltproject.org/gdeltv2/YYYYMMDDHHMMSS.translation.gkg.csv.zip
The "TR" (Translingual) files cover ~65 languages.

Output:
  gkg_raw.jsonl   -> one GKG record per line (the metadata stream)
  timeline.csv    -> [date, vol, tone] for correlation
  gkg_done.txt    -> manifest of files already processed (to RESUME after a crash)

Usage:
  python gdelt_raw.py            # download GKG, filter, aggregate; full text if FETCH_FULLTEXT
For a light TEST before unleashing it over months: keep END close to START.
"""

# --- imports --------------------------------------------------------------
import os                # stdlib: paths (to anchor outputs to the script's folder)
import requests          # HTTP (pip install requests)
import zipfile           # stdlib: read .zip archives
import io                # stdlib: treat downloaded bytes as an in-memory "file"
import csv               # stdlib: write the timeline CSV
import json              # stdlib: dict <-> JSON text
import time              # stdlib: pauses / backoff
from datetime import datetime, timedelta
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed

# --- configuration --------------------------------------------------------
BASE_URL = "http://data.gdeltproject.org/gdeltv2"
# A "browser-like" User-Agent (some servers filter bots).
HEADERS = {"User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/126.0.0.0 Safari/537.36")}

START = datetime(2024, 1, 1)         # window start (edit here)
END = datetime(2024, 1, 3)           # window end; for a TEST keep it close to START
STEP = timedelta(minutes=15)         # GDELT 2.0 publishes every 15 minutes

# --- TOPIC FILTER (configure here) ---------------------------------------
# Each GROUP = synonyms/aliases of ONE concept. A GKG row is kept if its entities
# match at least MIN_GROUPS groups. So:
#   - 1 group,  MIN_GROUPS=1  -> "every article about X";
#   - 3 groups, MIN_GROUPS=2  -> "at least 2 of 3 actors" (e.g. a multi-party event).
# Matching is lowercase and substring-based ('in'), so "iran" also matches
# "Iranian". The GKG spells names out in full, so a few aliases are usually enough.
TOPIC_GROUPS = [
    ("climate change", "global warming", "greenhouse gas"),
    # ("renewable", "solar power", "wind power"),   # add groups and raise MIN_GROUPS
]
MIN_GROUPS = 1
# All terms flattened into a single tuple, for the cheap pre-filter (see process_file).
ALL_TOKENS = tuple(t for group in TOPIC_GROUPS for t in group)

WORKERS = 10                         # parallel downloads (static files: polite but brisk)
FETCH_FULLTEXT = False               # METADATA run: GKG only (volume+tone+URL). Do the
                                     #   targeted full text afterwards via the harvester.
# os.path.dirname(__file__) = the folder WHERE THIS SCRIPT LIVES. Anchoring outputs
# here keeps the files inside the project no matter where you launch from.
HERE = os.path.dirname(os.path.abspath(__file__))
GKG_OUT = os.path.join(HERE, "gkg_raw.jsonl")
TIMELINE_OUT = os.path.join(HERE, "timeline.csv")
MANIFEST = os.path.join(HERE, "gkg_done.txt")
ARTICLES_OUT = os.path.join(HERE, "articles.jsonl")   # full text via harvester

# Field indices in the GKG 2.1 (TAB-separated). From the official codebook:
# 1=date, 3=domain, 4=URL, 7/8=themes, 9/10=locations, 11/12=persons,
# 13/14=organizations, 15=tone, 23=AllNames. Tone is a comma-separated list:
# the FIRST value is the document's average tone.
F_DATE, F_DOMAIN, F_URL, F_TONE, F_NAMES = 1, 3, 4, 15, 23
F_ENTITIES = (7, 8, 9, 10, 11, 12, 13, 14)   # entity fields to filter on
# -------------------------------------------------------------------------

session = requests.Session()
session.headers.update(HEADERS)


def slots(start, end, step=STEP):
    """GENERATOR of the 15-min grid timestamps, as YYYYMMDDHHMMSS strings.

    'yield' produces one value at a time without building the whole list in
    memory. start is rounded down to the full quarter-hour.
    """
    t = start.replace(minute=(start.minute // 15) * 15, second=0, microsecond=0)
    while t < end:
        yield t.strftime("%Y%m%d%H%M%S")
        t += step


def file_jobs(start, end):
    """For each slot, the TWO files (English + translingual). Yields (file_id, url).

    file_id is the manifest key: it tells us what we've already processed.
    """
    for ts in slots(start, end):
        yield f"{ts}.gkg", f"{BASE_URL}/{ts}.gkg.csv.zip"
        yield f"{ts}.translation.gkg", f"{BASE_URL}/{ts}.translation.gkg.csv.zip"


def download_zip(url, retries=2):
    """Download a .zip and return its BYTES, or None.

    404 = missing or future slot -> None immediately (no retry, it's normal).
    Other network hiccups -> backoff and retry.
    """
    for i in range(retries + 1):
        try:
            r = session.get(url, timeout=60)
            if r.status_code == 404:
                return None
            if r.status_code == 200:
                return r.content
        except requests.RequestException:
            pass
        time.sleep(1 + i)
    return None


def keep_row(fields):
    """True if the record's ENTITIES match at least MIN_GROUPS topic groups
    (see TOPIC_GROUPS)."""
    # Build a single lowercase "haystack" from the entity fields only (+ AllNames).
    # 'if i < len(fields)' guards against short/malformed rows.
    hay = " ".join(fields[i] for i in F_ENTITIES if i < len(fields))
    if len(fields) > F_NAMES:
        hay += " " + fields[F_NAMES]
    hay = hay.lower()
    # sum() over a sequence of bools counts the Trues (True == 1): how many groups hit.
    matched = sum(any(t in hay for t in group) for group in TOPIC_GROUPS)
    return matched >= MIN_GROUPS


def parse_row(fields):
    """From a GKG row (already split on TAB) -> a compact dict, or None if unusable.

    The dict carries the 'url' key exactly as the harvester expects it (direct reuse).
    """
    try:
        url = fields[F_URL]
        if not url:
            return None
        # tone = first number of the tone field's list (may be empty)
        tone_raw = fields[F_TONE].split(",")[0] if len(fields) > F_TONE else ""
        tone = float(tone_raw) if tone_raw not in ("", None) else None
        day = fields[F_DATE][:8]                       # "20240101001500" -> "20240101"
        date_iso = f"{day[:4]}-{day[4:6]}-{day[6:8]}"  # -> "2024-01-01"
        return {
            "date": date_iso,
            "datetime": fields[F_DATE],
            "domain": fields[F_DOMAIN],
            "url": url,
            "seendate": fields[F_DATE],   # name expected by harvester.parse()
            "tone": tone,
        }
    except (IndexError, ValueError):
        return None


def process_file(file_id, url):
    """Download ONE .zip, open it in memory, filter the rows -> list of records.

    Returns (file_id, records): the caller uses file_id to mark the manifest once
    the records have been written to disk.
    """
    content = download_zip(url)
    if not content:                       # 404 / error / future slot
        return file_id, []
    try:
        # io.BytesIO presents the downloaded bytes as if they were an open file.
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            name = z.namelist()[0]        # the zip holds a single CSV
            raw = z.read(name).decode("utf-8", "replace")
    except (zipfile.BadZipFile, IndexError):
        return file_id, []                # sometimes an error HTML arrives instead of the zip
    recs = []
    for line in raw.splitlines():
        if not line:
            continue
        # CHEAP pre-filter: if the raw line contains NO term from ANY group, skip
        # it without even splitting on TAB. The vast majority of rows are off-topic,
        # and this discards them at near-zero cost. (If ALL_TOKENS is empty, no pre-filter.)
        if ALL_TOKENS:
            low = line.lower()
            if not any(t in low for t in ALL_TOKENS):
                continue
        fields = line.split("\t")
        # CONFIRM on the entity fields: at least MIN_GROUPS groups.
        if not keep_row(fields):
            continue
        rec = parse_row(fields)
        if rec:
            recs.append(rec)
    return file_id, recs


def load_done():
    """Set of file_ids already processed (from the manifest), to RESUME.

    If the file doesn't exist yet -> empty set (first run).
    """
    try:
        with open(MANIFEST, encoding="utf-8") as f:
            return {line.strip() for line in f if line.strip()}
    except FileNotFoundError:
        return set()


def aggregate_and_urls():
    """Re-read gkg_raw.jsonl (ALL of it, including previous runs) and produce:
      - timeline.csv with [date, vol, tone] (vol=count, tone=mean);
      - the list of metadata with UNIQUE URLs for the full text.
    Reading from disk (not from memory) makes aggregation safe across resumes.
    """
    vol = defaultdict(int)                 # date -> n. articles
    tone_sum = defaultdict(float)          # date -> sum of tones
    tone_n = defaultdict(int)              # date -> how many valid tones
    seen, metas = set(), []
    with open(GKG_OUT, encoding="utf-8") as f:
        for line in f:
            rec = json.loads(line)
            vol[rec["date"]] += 1
            if rec.get("tone") is not None:
                tone_sum[rec["date"]] += rec["tone"]
                tone_n[rec["date"]] += 1
            u = rec["url"]
            if u not in seen:              # unique URLs so we don't re-download the same page
                seen.add(u)
                metas.append(rec)

    with open(TIMELINE_OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "vol", "tone"])
        for date in sorted(vol):
            mean = round(tone_sum[date] / tone_n[date], 4) if tone_n[date] else ""
            w.writerow([date, vol[date], mean])
    print(f"\nTimeline: {len(vol)} days -> {TIMELINE_OUT}")
    print(f"Unique URLs for full text: {len(metas)}")
    return metas


def main():
    done = load_done()                     # what I've already done (resume)
    jobs = [(fid, url) for fid, url in file_jobs(START, END) if fid not in done]
    print(f"Files to process: {len(jobs)} (skipped {len(done)} already done)")

    kept = 0
    # Open JSONL and manifest in APPEND ('a'): add at the end without wiping
    # previous runs. Write ONLY from the main thread (here, as the futures
    # complete): that keeps file writes thread-safe.
    with open(GKG_OUT, "a", encoding="utf-8") as fout, \
         open(MANIFEST, "a", encoding="utf-8") as fdone, \
         ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = [pool.submit(process_file, fid, url) for fid, url in jobs]
        for n, fut in enumerate(as_completed(futures), 1):
            file_id, recs = fut.result()
            for rec in recs:
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                kept += 1
            fdone.write(file_id + "\n")
            if n % 200 == 0:               # a breath of progress every 200 files
                fout.flush(); fdone.flush()
                print(f"  ...{n}/{len(jobs)} files, {kept} records kept so far")
    print(f"Ingest done: {kept} GKG records appended to {GKG_OUT}")

    # Aggregate (timeline) and derive the unique URLs.
    metas = aggregate_and_urls()

    # Full text: reuse the harvester's engine on the GKG URLs.
    if FETCH_FULLTEXT and metas:
        print("\n== Full text via harvester ==")
        from harvester import scrape_metas
        scrape_metas(metas, out=ARTICLES_OUT)


if __name__ == "__main__":
    main()
