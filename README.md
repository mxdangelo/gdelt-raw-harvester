# gdelt-raw-harvester

Two small, dependency-light Python tools for pulling **large volumes of news data
from [GDELT](https://www.gdeltproject.org/)** and harvesting the **full text** of
the matching articles — built to get around the two limits everyone hits first.

## The two limits, and how this gets around them

**1. The DOC API returns at most 250 articles per call, with no pagination.**
A busy topic on a wide window has thousands of articles; a single `ArtList` call
silently truncates to 250. There is no `page=2`.

> **Fix (`harvester.py`): adaptive recursive time-slicing.** Since you can't
> paginate, the *time window becomes the pagination*. Query a window; if it comes
> back full (≥ 250) it's saturating, so split it in half and recurse on each half,
> until every slice falls under 250. It self-calibrates to article density —
> wide slices in quiet periods, minute-wide slices around spikes — without wasting
> calls.

**2. The DOC API rate-limits heavy queries (e.g. a long *timeline*).** Resting
doesn't unblock it: it isn't a timed ban, it's the *cost of the query* being
refused.

> **Fix (`gdelt_raw.py`): bypass the API and read the raw GKG files.** GDELT
> publishes a static [GKG 2.0](https://www.gdeltproject.org/data.html#rawdatafiles)
> file every 15 minutes. Static files have no query rate limit. The file URLs are
> predictable, so you don't even download the masterfilelist — you generate the
> timestamp grid (`:00 :15 :30 :45`), build the URLs, download in parallel, and
> **filter the topic locally on your own machine**. You get volume, tone and the
> article URL, and the data volume jumps by an order of magnitude.

Both paths converge on the **same full-text engine** (`scrape_metas`), which is
decoupled from where the URLs come from.

## What's in here

| File | What it does |
|---|---|
| `gdelt_raw.py` | Ingest the raw GDELT 2.0 **GKG** files (English + translingual). No DOC API, no rate limit. Generates the 15-min URL grid, downloads in parallel, filters your topic locally, and writes per-day **volume + tone** plus the article URLs. Has a manifest to resume after a crash. |
| `harvester.py` | The **adaptive slicer** (DOC API `ArtList` + recursive halving on the 250 cap) **and** the hand-rolled full-text scraper (`requests` + `BeautifulSoup`, parallel via `ThreadPoolExecutor`). `scrape_metas()` is reused by `gdelt_raw.py` to fetch full text from GKG URLs. |

Optional, *not included*: a `sentiment.py` exposing `score_texts(list[str]) ->
list[float]` — if present, `scrape_metas` enriches each article with sentiment;
if absent it's skipped cleanly. Language detection (`langdetect`) is optional too.

## Quick start

```bash
pip install -r requirements.txt

# Edit the CONFIG block at the top of each file (topic keywords, date window, langs).

# A) Raw GKG path — volume + tone + URLs, no rate limit:
python gdelt_raw.py        # -> gkg_raw.jsonl, timeline.csv, gkg_done.txt

# B) DOC API path — adaptive slicing past the 250 cap, then full text:
python harvester.py        # -> articles.jsonl
```

Both are configured in the `--- configurazione ---` block at the top of each
file: the **topic** (`TOPIC_GROUPS` in `gdelt_raw.py`, `BASE` query in
`harvester.py`), the **date window** (`START`/`END`), and the **languages**.
Keep the window small for a first run.

### The topic filter (`gdelt_raw.py`)

Each *group* is a set of synonyms for one concept; a record is kept if it matches
at least `MIN_GROUPS` of them. So one group with `MIN_GROUPS=1` means "anything
about X"; three groups with `MIN_GROUPS=2` means "at least 2 of these 3 actors"
(handy for multi-party events). The default ships with a `climate change` example.

## Notes

- **Be polite.** Defaults are parallel but reasonable; raise the worker counts at
  your own risk and respect the source sites' load.
- **Translingual.** GDELT's `.translation.gkg` files cover ~65 languages; on the
  DOC API side, English keywords search the translated text, then `sourcelang:`
  filters by language.
- **Non-ASCII on Windows.** If a `print` crashes with `UnicodeEncodeError`, run
  with `PYTHONUTF8=1` (the file writers already use `encoding="utf-8"` /
  `ensure_ascii=False`).
- These tools were extracted from a university data project; the code is heavily
  commented so it doubles as a walkthrough of the GDELT quirks.

## License

MIT — see [LICENSE](LICENSE).
