"""
Adaptive GDELT -> full-text harvester. Hand-rolled scraper (no Scrapy).

- URL source: GDELT DOC API (ArtList, max 250 per call, NO pagination).
- Volume: the time window IS the pagination -> adaptive recursive slicing.
  If a slice comes back >= 250 it's saturating (it's truncating): halve it and
  retry, until every slice drops below the cap. This self-calibrates to density
  (dead spells = wide slices, spikes = narrow slices) without wasting calls.
- Full text: requests + BeautifulSoup, concurrency via ThreadPoolExecutor
  (what Scrapy would do in middlewares, here by hand).
- Output: JSON Lines, one article per line.

Two doors into GDELT, SAME full-text engine (scrape_metas):
  - this one (DOC API artlist, with adaptive slicing) -> main();
  - the raw GKG files (no rate limit)                 -> gdelt_raw.py, which imports
    scrape_metas and feeds it the GKG URLs.

NB: sentiment enrichment is OPTIONAL. If a `sentiment.py` module exists exposing
`score_texts(list[str]) -> list[float]`, scrape_metas uses it; otherwise it skips
sentiment without error (see the try/except at the end of scrape_metas).
"""

# --- imports --------------------------------------------------------------
import requests        # HTTP (install: pip install requests)
import json            # stdlib: dict <-> JSON text
import time            # stdlib: pauses with time.sleep()
from bs4 import BeautifulSoup   # BeautifulSoup: HTML parsing (pip install beautifulsoup4)
# ThreadPoolExecutor: runs several functions "in parallel" across threads;
# as_completed: iterates results as they FINISH (not in submission order).
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta   # timedelta = a DURATION (e.g. 15 minutes)

GDELT = "https://api.gdeltproject.org/api/v2/doc/doc"
# A real-browser User-Agent (some servers filter bots).
HEADERS = {"User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/126.0.0.0 Safari/537.36")}

# --- configuration --------------------------------------------------------
START = datetime(2024, 1, 1)
END = datetime(2024, 1, 8)
# QUERY in DOC API syntax. Keywords must be IN ENGLISH: GDELT searches the
# translated text, so an English query also catches articles in other languages
# (then filtered by language with sourcelang, see below). Adapt this to your topic.
BASE = '("climate change" OR "global warming") (policy OR summit OR emissions OR agreement)'
# Languages: English NAME in UPPERCASE. Each language = another 250-per-slice pass
# -> more volume but more scraping. For a light run keep only ENGLISH.
LANGS = ["ENGLISH", "SPANISH", "FRENCH", "GERMAN"]
FLOOR = timedelta(minutes=15)   # minimum slice duration: guards against infinite recursion
WORKERS = 24                    # parallel downloads (I/O-bound: higher is usually better)
MIN_CHARS = 200                 # drop empty / paywall / placeholder pages
OUT = "articles.jsonl"
# -------------------------------------------------------------------------

# requests.Session(): ONE object reused for all calls. It keeps the connection
# alive (faster) and remembers headers/cookies. Better than a bare requests.get()
# every time.
session = requests.Session()
session.headers.update(HEADERS)   # .update() merges this dict into the default headers


def gdelt_call(query, start, end, retries=2):
    """One DOC API call -> up to 250 articles (metadata only, not the text).

    'retries=2' is a parameter with a DEFAULT value: if you don't pass it, it's 2.
    """
    params = {
        "query": query, "mode": "ArtList", "format": "json",
        "maxrecords": 250, "sort": "dateasc",   # dateasc = oldest first
        "startdatetime": start.strftime("%Y%m%d%H%M%S"),
        "enddatetime": end.strftime("%Y%m%d%H%M%S"),
    }
    # range(retries + 1) -> 0, 1, 2 : initial attempt + 2 retries
    for i in range(retries + 1):
        try:
            r = requests.get(GDELT, params=params, headers=HEADERS, timeout=60)
            if r.status_code == 200:            # 200 = OK
                # .get("articles", []) : if the key is missing, return an empty list
                return r.json().get("articles", [])
        except requests.RequestException:       # network errors (timeout, DNS...)
            pass                                # 'pass' = do nothing, retry
        time.sleep(2 + i)                       # backoff: wait a bit longer each time
    return []                                   # all attempts failed


def harvest(query, start, end):
    """RECURSION: a function that calls itself on smaller chunks.

    - base case: the slice returns < 250 (or is already too narrow) -> keep it.
    - recursive case: the slice is saturated -> split it in half and call harvest
      on each half. The two resulting lists are concatenated with '+'.
    """
    arts = gdelt_call(query, start, end)
    # Condition: saturated (>=250) AND still wider than the allowed minimum.
    if len(arts) >= 250 and (end - start) > FLOOR:
        # (end - start) is a subtraction of dates -> gives a timedelta (duration).
        # Divided by 2 = half the duration; added to start = the midpoint instant.
        mid = start + (end - start) / 2
        print(f"  saturated {start:%m-%d %H:%M} -> {end:%m-%d %H:%M} "
              f"({len(arts)}): splitting")
        # Two recursive calls; '+' joins the two lists into one.
        return harvest(query, start, mid) + harvest(query, mid, end)
    print(f"  ok        {start:%m-%d %H:%M} -> {end:%m-%d %H:%M}: {len(arts)} articles")
    time.sleep(1)        # be gentle with the API between slices
    return arts


def fetch(url, retries=1):
    """Download an article's HTML, with retry + backoff. Uses the Session.

    Short timeout and a single retry: for full text, a page that doesn't respond
    within ~12s isn't worth the wait (these are thousands of URLs, many dead or
    very slow).
    """
    for i in range(retries + 1):
        try:
            r = session.get(url, timeout=12)
            if r.status_code == 200:
                return r.text           # r.text = the page body as a string
        except requests.RequestException:
            pass
        time.sleep(1 + i)
    return None                         # None = "I couldn't" (see scrape_one)


def parse(html, meta):
    """Extract the fields from a page. Returns a dict (it becomes one JSONL line)."""
    soup = BeautifulSoup(html, "html.parser")   # 'soup' = navigable tree of the HTML
    # GENERATOR EXPRESSION inside join(): for each <p> on the page take the clean
    # text and join them with a newline. find_all("p") = all paragraphs.
    text = "\n".join(p.get_text(" ", strip=True) for p in soup.find_all("p"))
    # Returns a dictionary. .get("x") reads a GDELT metadata field;
    # if it's missing, .get returns None without error.
    return {
        "url": meta.get("url"),
        "domain": meta.get("domain"),
        # 'language' is added by scrape_metas (langdetect on the text).
        "seendate": meta.get("seendate"),
        # CONDITIONAL EXPRESSION (ternary): A if condition else B.
        # If there's a <title> use it, otherwise fall back to the GDELT title.
        "title": (soup.title.string or "").strip() if soup.title
                 else meta.get("title", ""),
        "text": text,
        "chars": len(text),             # len() = length (here, number of characters)
    }


def scrape_one(meta):
    """Download + extract ONE article. Returns the dict, or None if anything fails."""
    html = fetch(meta["url"])
    if not html:                        # 'if not html' = if html is None/empty
        return None
    try:
        return parse(html, meta)
    except Exception:                   # a malformed site must not stop everything
        return None


def scrape_metas(metas, out=OUT, workers=WORKERS, min_chars=MIN_CHARS):
    """From a list of METADATA (dicts with at least 'url') -> full text (+ optional sentiment).

    This is the heart of the harvester, decoupled from the source: it does NOT know
    where the URLs come from. They're passed by main() (DOC API artlist) or by
    gdelt_raw.py (raw GKG files). So the same scraping engine serves both doors.
    Returns the list of saved records.
    """
    # 1) dedup by URL (the same page can arrive from different slices/languages).
    # A set() is a collection WITHOUT duplicates and with very fast lookup:
    # perfect for remembering URLs already seen.
    seen, uniq = set(), []
    for m in metas:
        u = m.get("url")
        if u and u not in seen:         # if there's a URL and I haven't seen it yet
            seen.add(u)                 # .add() on a set
            uniq.append(m)              # .append() on a list
    print(f"\nUnique URLs: {len(uniq)} (from {len(metas)} raw)")

    # 2) full text concurrently, with INCREMENTAL WRITING: every downloaded page
    #    hits disk RIGHT AWAY (still without sentiment). So a crash mid-run doesn't
    #    lose the download work (the slow part).
    #    'enumerate(..., 1)' numbers the futures as they finish -> progress.
    recs = []
    with open(out, "w", encoding="utf-8") as f, \
         ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(scrape_one, m) for m in uniq]
        for done, fut in enumerate(as_completed(futures), 1):
            rec = fut.result()          # .result() = the value returned by scrape_one
            if rec and rec["chars"] > min_chars:
                recs.append(rec)
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if done % 250 == 0:         # every 250: print progress and flush
                f.flush()
                print(f"  ...{done}/{len(uniq)} fetched, {len(recs)} with text")
    print(f"Articles with text: {len(recs)}")

    # 3) ENRICHMENT in batch (outside the threads): language from text + sentiment.
    #    Each has its own try/except: if one fails/is missing, the other and the file stay valid.
    # 3a) language with langdetect (optional). seed=0 -> reproducible; single-threaded
    #     because langdetect is NOT thread-safe. detect() can raise on ambiguous text.
    try:
        from langdetect import detect, DetectorFactory
        DetectorFactory.seed = 0
        for rec in recs:
            try:
                rec["language"] = detect(rec["text"][:1000])
            except Exception:
                rec["language"] = "unknown"   # empty/ambiguous text
        print("Language detected for each article.")
    except Exception as e:
        print(f"language skipped ({e}) -> pip install langdetect")
    # 3b) OPTIONAL sentiment: used only if a sentiment.py module exists exposing
    #     score_texts(list[str]) -> list[float]. Otherwise it's skipped without error.
    try:
        from sentiment import score_texts
        for rec, s in zip(recs, score_texts([r["text"] for r in recs])):
            rec["sentiment"] = round(s, 3)   # typically in [-1, +1]
        print("Sentiment computed for each article.")
    except Exception as e:
        print(f"sentiment skipped ({e}) -> no sentiment.py module (optional)")

    # 4) final rewrite of the JSONL with the enriched fields (language + sentiment).
    #    Always run; ensure_ascii=False keeps non-Latin scripts intact.
    with open(out, "w", encoding="utf-8") as f:
        for rec in recs:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"Saved {len(recs)} articles to {out}")
    return recs


def main():
    # metadata via adaptive slicing, across all languages (each language = +250/slice).
    # NB: this is the "DOC API artlist" door. The "raw files" door lives in
    # gdelt_raw.py, which reuses scrape_metas() for the full text.
    metas = []
    for lang in LANGS:
        print(f"\n== language {lang} ==")
        # '+=' on a list = extend: appends all the collected elements.
        metas += harvest(f"{BASE} sourcelang:{lang}", START, END)
    scrape_metas(metas)


if __name__ == "__main__":             # runs only if you launch the file directly
    main()
