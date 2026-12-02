import os, sys, configparser, logging, pathlib, shutil, traceback
import threading, concurrent
import concurrent.futures
import sqlite3
import time, datetime, re
import csv, json, html, zipfile
from urllib.parse import urlparse, urlunparse, urljoin
import requests, urllib3
import bs4
import ollama

BASE_DIR: pathlib.Path | None = None
LOGS_DIR: pathlib.Path | None = None
DB_PATH: pathlib.Path | None = None
ENV_FILE: pathlib.Path | None = None

RUN_TIMESTAMP = None
RUN_STARTED_AT = None
LOGGER = logging.getLogger("URLOrganizer2")
HTTP_SESSION = None
DB_LOCK = None
PUSHBULLET_API_KEY = ""

OLLAMA_MODEL = "llama3.2"
OLLAMA_HOST = "http://localhost:11434"
OLLAMA_ENABLED = True
OLLAMA_TIMEOUT = 25
CLASSIFY_WORKERS = 2
CLASSIFY_ALL_DB = False

FETCH_WORKERS = 16
REQUEST_TIMEOUT = 10
DEAD_STATUS_CODES = None  # definitive "gone" codes only
CAVEAT_STATUS_CODES = None  # failures that may be transient/blocked; need manual review
PROTECTED_STATUS_CODES = None
SUSPECT_BODY_BYTES = 512
SNIPPET_MAX_CHARS = 1500
DEFAULT_HEADERS = None

# Categories that support [recent|current|dated] freshness prefixes
# Ordered by domain from most specific to least specific
AGE_PREFIXED_BASE_CATEGORIES = [
    # AI & Programming
    "artificial intelligence programming",
    "news artificial intelligence",
    "news programming",
    # News
    "news medical",
    "news health",
    "news tech",
    "news political",
    # Games
    "games wow",
    "games dnd",
    "games non-wow",
    # Shows & Movies
    "shows anime",
    "shows tv",
    "movies scifi",
    "movies fantasy",
    "movies horror",
    # Standalone / Platform
    "transformers",
    "youtube",
]

# Categories kept without a [recent|current|dated] prefix
# Ordered by domain from most specific to least specific
STATIC_CATEGORIES = [
    # Books
    "books programming",
    "books scifi",
    "books fantasy",
    "books other",
    # Products
    "products video games",
    "products tech",
    "products toys",
    "products other",
    # Cooking
    "cooking dessert",
    "cooking snack",
    "cooking meal",
    "cooking other",
    # Magick
    "magick runes",
    "magick sigils",
    "magick spells",
    "magick other",
    # Holidays
    "holiday halloween",
    "holiday xmas",
    # Visuals & Code/Reference
    "infographics",
    "digital graphics",
    "art",
    "programming repositories",
    "reference misc",
]

ALL_BASE_CATEGORIES = AGE_PREFIXED_BASE_CATEGORIES + STATIC_CATEGORIES

_META_DATE_ATTRS = (
    {"property": re.compile(r"^(?:article:published_time|article:modified_time|og:updated_time)$", re.I)},
    {"name": re.compile(r"^(?:pubdate|publish-date|date|dc\.date|dc\.date\.issued|dcterms\.created|sailthru\.date)$", re.I)},
    {"itemprop": re.compile(r"^(?:datePublished|dateModified|uploadDate)$", re.I)},
)

_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")
_HOST_LIKE_RE = re.compile(
    r"^(?:"
    r"(?:\d{1,3}\.){3}\d{1,3}(?::\d{1,5})?"
    r"|(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}(?::\d{1,5})?"
    r")(?:[/?#].*)?$"
)
_MD_LINK_RE = re.compile(r"^\[[^\]]*\]\(([^)]+)\)$")


def _clean_env_value(raw_val: str) -> str:
    """Strip inline comments, quotes, brackets, and Markdown link wrappers from an env/config value."""
    val = (raw_val or "").strip()
    md_match = _MD_LINK_RE.match(val)
    if md_match:
        val = md_match.group(1).strip()

    in_single = False
    in_double = False
    escaped = False
    cleaned_chars = []
    for ch in val:
        if escaped:
            cleaned_chars.append(ch)
            escaped = False
            continue
        if ch == "\\":
            cleaned_chars.append(ch)
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            break
        cleaned_chars.append(ch)

    val = "".join(cleaned_chars).strip()
    val = val.strip('"').strip("'").strip("[]<>").strip()
    return val


def _is_dns_resolution_error(exc: BaseException) -> bool:
    """Return True if an exception chain indicates a DNS / hostname lookup failure."""
    seen = set()
    stack = [exc]
    while stack:
        cur = stack.pop()
        if cur is None or id(cur) in seen:
            continue
        seen.add(id(cur))

        msg = str(cur).lower()
        cls_name = type(cur).__name__.lower()
        if (
            "nameresolutionerror" in cls_name
            or "getaddrinfo failed" in msg
            or "failed to resolve" in msg
            or "name or service not known" in msg
            or "nodename nor servname provided" in msg
            or "[errno 11001]" in msg
            or "[errno 11002]" in msg
        ):
            return True

        for attr in ("reason", "__cause__", "__context__"):
            nxt = getattr(cur, attr, None)
            if nxt is not None and id(nxt) not in seen:
                stack.append(nxt)
        if hasattr(cur, "args") and isinstance(cur.args, (tuple, list)):
            for arg in cur.args:
                if isinstance(arg, BaseException) and id(arg) not in seen:
                    stack.append(arg)
    return False


def normalize_url(raw_url: str | None) -> tuple[str | None, str | None]:
    """
    Normalize a raw URL string for HTTP(S) fetching and database storage.

    Returns:
        tuple[str | None, str | None]: `(normalized_url, reason_if_invalid)`
    """
    if not raw_url or not isinstance(raw_url, str):
        return None, "Empty URL"

    candidate = _clean_env_value(raw_url)
    if not candidate:
        return None, "Blank URL after trimming"

    candidate = re.sub(r"[\r\n\t]+", "", candidate).strip()

    if not _SCHEME_RE.match(candidate):
        if candidate.startswith("//"):
            candidate = f"https:{candidate}"
        elif _HOST_LIKE_RE.match(candidate):
            candidate = f"https://{candidate}"
        else:
            return None, f"Unsupported or relative target without HTTP(S) scheme: '{candidate}'"

    parsed = urlparse(candidate)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        return None, f"Non-HTTP(S) scheme '{scheme}' not supported"

    hostname = (parsed.hostname or "").strip().lower()
    if not hostname:
        return None, f"Missing hostname in URL: '{candidate}'"

    netloc = hostname
    try:
        port = parsed.port
    except ValueError:
        return None, f"Invalid port in URL: '{candidate}'"

    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        netloc = f"{netloc}:{port}"

    if parsed.username:
        auth = parsed.username
        if parsed.password:
            auth = f"{auth}:{parsed.password}"
        netloc = f"{auth}@{netloc}"

    path = parsed.path or "/"
    normalized = urlunparse((scheme, netloc, path, parsed.params, parsed.query, ""))
    return normalized, None


def _build_url_context_summary(url: str, fallback_title: str | None = None, reason: str | None = None) -> str:
    """Build helpful domain/path/filename context when page text is missing or restricted."""
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path_parts = [p for p in (parsed.path or "").split("/") if p]
    path_hint = " / ".join(path_parts[:6]) if path_parts else ""
    parts = [f"Domain: {host}" if host else ""]
    if path_hint:
        parts.append(f"Path: {path_hint}")
    if fallback_title:
        parts.append(f"Label: {fallback_title}")
    if reason:
        parts.append(f"Note: {reason}")
    return " | ".join(p for p in parts if p) or url


def _parse_date_to_utc(raw_val: str | None) -> datetime.datetime | None:
    """Parse ISO-8601, YYYY-MM-DD, or 'YYYY-MM-DD HH:MM:SS' strings into a timezone-aware UTC datetime."""
    if not raw_val or not isinstance(raw_val, str):
        return None
    s = raw_val.strip()
    if not s:
        return None

    if s.endswith("Z") or s.endswith("z"):
        s = s[:-1] + "+00:00"

    try:
        dt = datetime.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=datetime.timezone.utc)
        return dt.astimezone(datetime.timezone.utc)
    except ValueError:
        pass

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%Y/%m/%d", "%b %d, %Y", "%B %d, %Y"):
        try:
            dt = datetime.datetime.strptime(s[:26], fmt)
            return dt.replace(tzinfo=datetime.timezone.utc)
        except ValueError:
            continue

    return None


def extract_meta_date_utc(html_bytes_or_str: bytes | str | None) -> str | None:
    """
    Extract a publication/modification date from HTML <meta> or <time datetime="..."> tags
    and normalize it to 'YYYY-MM-DD HH:MM:SS' in UTC. Returns None if not found/unparseable.
    """
    if not html_bytes_or_str:
        return None

    try:
        soup = bs4.BeautifulSoup(html_bytes_or_str, "html.parser")
    except Exception:
        return None

    candidates: list[str] = []
    for attrs in _META_DATE_ATTRS:
        for tag in soup.find_all("meta", attrs=attrs):
            val = tag.get("content")
            if isinstance(val, str) and val.strip():
                candidates.append(val.strip())

    for time_tag in soup.find_all("time"):
        dt_attr = time_tag.get("datetime")
        if isinstance(dt_attr, str) and dt_attr.strip():
            candidates.append(dt_attr.strip())

    for raw in candidates:
        parsed_dt = _parse_date_to_utc(raw)
        if parsed_dt is not None:
            return parsed_dt.strftime("%Y-%m-%d %H:%M:%S")

    return None


def compute_age_bucket(
    meta_date: str | None = None,
    created_at: str | None = None,
    now_utc: datetime.datetime | None = None,
) -> tuple[str, str]:
    """
    Determine freshness bucket ('recent', 'current', 'dated') from:
      1. meta_date (preferred site metadata date)
      2. created_at (fallback DB/record timestamp)
      3. now_utc (last-resort fallback if neither parses)

    Rules:
      - <= 1 week old  -> 'recent'
      - < 1 year old   -> 'current'
      - >= 1 year old  -> 'dated'

    Returns:
        tuple[str, str]: `(bucket, source_used)`
    """
    ref_now = now_utc or datetime.datetime.now(datetime.timezone.utc)

    chosen_dt = _parse_date_to_utc(meta_date)
    source_used = "meta_date"

    if chosen_dt is None:
        chosen_dt = _parse_date_to_utc(created_at)
        source_used = "created_at"

    if chosen_dt is None:
        chosen_dt = ref_now
        source_used = "fallback_now"

    age_days = max(0.0, (ref_now - chosen_dt).total_seconds() / 86400.0)
    if age_days <= 7.0:
        return "recent", source_used
    if age_days < 365.0:
        return "current", source_used
    return "dated", source_used


def _normalize_base_category(raw_cat: str | None) -> str:
    """Map model output or aliases onto a canonical base category name."""
    cleaned = re.sub(r"^\[[^\]]+\]\s*", "", str(raw_cat or "").strip().lower())
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    cleaned = cleaned.replace("( to buy )", " ").replace("(to buy)", " ")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    alias_map = {
        "ai": "news artificial intelligence",
        "artificial_intelligence": "news artificial intelligence",
        "artificial intelligence": "news artificial intelligence",
        "ai_ml": "news artificial intelligence",
        "news_artificial_intelligence": "news artificial intelligence",
        "ai programming": "artificial intelligence programming",
        "artificial_intelligence_programming": "artificial intelligence programming",
        "ai_programming": "artificial intelligence programming",
        "news_tech": "news tech",
        "tech news": "news tech",
        "news_health": "news health",
        "health news": "news health",
        "news_medical": "news medical",
        "medical news": "news medical",
        "news_bio": "news medical",
        "news bio": "news medical",
        "bio news": "news medical",
        "biotech news": "news medical",
        "news_political": "news political",
        "politics": "news political",
        "political news": "news political",
        "news_programming": "news programming",
        "programming news": "news programming",
        "programming respositories": "programming repositories",
        "programming repositories": "programming repositories",
        "repositories": "programming repositories",
        "repos": "programming repositories",
        "github": "programming repositories",
        "shows_anime": "shows anime",
        "anime": "shows anime",
        "shows_tv": "shows tv",
        "tv": "shows tv",
        "tv shows": "shows tv",
        "movies_scifi": "movies scifi",
        "sci-fi movies": "movies scifi",
        "scifi movies": "movies scifi",
        "movies_fantasy": "movies fantasy",
        "fantasy movies": "movies fantasy",
        "movies_horror": "movies horror",
        "horror movies": "movies horror",
        "games_wow": "games wow",
        "wow": "games wow",
        "world of warcraft": "games wow",
        "games_dnd": "games dnd",
        "games dunegoens and dragones or dnd": "games dnd",
        "dungeons and dragons": "games dnd",
        "dnd": "games dnd",
        "games_non-wow": "games non-wow",
        "games_non_wow": "games non-wow",
        "games non wow": "games non-wow",
        "gaming": "games non-wow",
        "books_scifi": "books scifi",
        "books_fantasy": "books fantasy",
        "books_programming": "books programming",
        "books_other": "books other",
        "products_tech": "products tech",
        "products to buy tech": "products tech",
        "products_video_games": "products video games",
        "products to buy video games": "products video games",
        "video games to buy": "products video games",
        "products_toys": "products toys",
        "products to buy toys": "products toys",
        "products_other": "products other",
        "products to buy other": "products other",
        "transformers_tcg": "transformers",
        "yt": "youtube",
        "youtube_video": "youtube",
        "youtube_videos": "youtube",
        "videos": "youtube",
        "magick_runes": "magick runes",
        "runes": "magick runes",
        "magick_sigils": "magick sigils",
        "sigils": "magick sigils",
        "magick_spells": "magick spells",
        "spells": "magick spells",
        "magick_other": "magick other",
        "magick": "magick other",
        "holiday_halloween": "holiday halloween",
        "halloween": "holiday halloween",
        "holiday_xmas": "holiday xmas",
        "xmas": "holiday xmas",
        "christmas": "holiday xmas",
        "holiday christmas": "holiday xmas",
        "digital_graphics": "digital graphics",
        "graphics": "digital graphics",
        "infographic": "infographics",
        "cooking_dessert": "cooking dessert",
        "dessert": "cooking dessert",
        "desserts": "cooking dessert",
        "cooking_meal": "cooking meal",
        "meal": "cooking meal",
        "meals": "cooking meal",
        "recipe": "cooking meal",
        "recipes": "cooking meal",
        "cooking_snack": "cooking snack",
        "snack": "cooking snack",
        "snacks": "cooking snack",
        "cooking_other": "cooking other",
        "cooking": "cooking other",
        "other": "reference misc",
        "misc": "reference misc",
        "unknown": "unknown",
    }

    mapped = alias_map.get(cleaned, cleaned)
    if mapped in ALL_BASE_CATEGORIES or mapped == "unknown":
        return mapped
    return "unknown"


def format_final_category(base_category: str, age_bucket: str) -> str:
    """Apply '[bucket] ' prefix only to categories in AGE_PREFIXED_BASE_CATEGORIES."""
    if base_category == "unknown":
        return "unknown"
    if base_category in AGE_PREFIXED_BASE_CATEGORIES:
        return f"[{age_bucket}] {base_category}"
    return base_category


_CLASSIFY_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "reasoning": {"type": "string"},
        "category": {"type": "string", "enum": ALL_BASE_CATEGORIES + ["unknown"]},
        "tags": {
            "type": "array",
            "items": {"type": "string"},
            "maxItems": 5,
        },
    },
    "required": ["reasoning", "category", "tags"],
}


def classify_with_ollama(
    url: str,
    title: str | None = None,
    snippet: str | None = None,
    description: str | None = None,
    source: str | None = None,
    meta_date: str | None = None,
    created_at: str | None = None,
) -> tuple[str, str | None]:
    """
    Classify a link using Ollama into a final category string (with [recent|current|dated]
    prefix when applicable) and comma-separated tags.

    Age bucket is computed deterministically in Python: preferring `meta_date` from the
    site and falling back to `created_at`.
    """
    if not OLLAMA_ENABLED:
        return "unknown", None

    age_bucket, age_source = compute_age_bucket(meta_date=meta_date, created_at=created_at)

    parsed = urlparse(url)
    domain = (parsed.hostname or "").lower()
    path = parsed.path or "/"
    effective_snippet = (snippet or "").strip() or _build_url_context_summary(url, fallback_title=title)

    prompt = (
        "You are a bookmark and link classifier. Given the link metadata below, first write a "
        "brief 1-sentence 'reasoning' explaining what the link is about, then choose the single "
        "best 'category' from the allowed list (do NOT include age prefixes like [recent] in "
        "'category'), and provide 2 to 5 concise lowercase 'tags'.\n"
        "Disambiguation rules:\n"
        "- Use 'artificial intelligence programming' for coding with AI, LLMs, agents, or ML dev tools.\n"
        "- Use 'news artificial intelligence' for general AI/LLM/research news and updates.\n"
        "- Use 'news programming' for software/language/dev news not centered on AI.\n"
        "- Use 'news medical' for medical, clinical, healthcare, or biotech/life-science news.\n"
        "- Use 'news health' for general wellness, personal health, or public health coverage.\n"
        "- Use 'programming repositories' for code hosting repos (e.g., GitHub/GitLab projects).\n"
        "- Use 'games wow' for World of Warcraft, 'games dnd' for D&D / tabletop RPGs, and 'games non-wow' for other games.\n"
        "- Use 'products video games' for buying games/consoles/controllers, 'products tech' for gadgets/hardware, "
        "'products toys' for toys/collectibles, and 'products other' for other items to buy.\n"
        "- Use 'magick runes', 'magick sigils', 'magick spells', or 'magick other' for occult/magick topics.\n"
        "- Use 'holiday halloween' or 'holiday xmas' for Halloween or Christmas/holiday content.\n"
        "- Use 'digital graphics', 'art', or 'infographics' for visual design, artwork, or data/visual charts.\n"
        "- Use 'cooking dessert', 'cooking snack', 'cooking meal', or 'cooking other' for recipes, food prep, and cooking topics.\n"
        f"Allowed categories: {', '.join(ALL_BASE_CATEGORIES + ['unknown'])}\n\n"
        f"URL: {url}\n"
        f"Domain: {domain}\n"
        f"Path: {path}\n"
        f"Source: {source or 'unknown'}\n"
        f"Title: {title or 'N/A'}\n"
        f"Description: {description or 'N/A'}\n"
        f"Content Snippet: {effective_snippet[:1200]}\n"
    )

    try:
        client = ollama.Client(host=OLLAMA_HOST, timeout=OLLAMA_TIMEOUT)
        response = client.chat(
            model=OLLAMA_MODEL,
            messages=[{"role": "user", "content": prompt}],
            format=_CLASSIFY_JSON_SCHEMA,
            options={"temperature": 0.15},
        )
        content = ""
        if isinstance(response, dict):
            content = (response.get("message") or {}).get("content") or ""
        else:
            msg = getattr(response, "message", None)
            content = getattr(msg, "content", "") or ""

        content = content.strip()
        if content.startswith("```"):
            content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content, flags=re.DOTALL).strip()

        parsed_json = None
        try:
            parsed_json = json.loads(content)
        except json.JSONDecodeError:
            match = re.search(r"\{.*\}", content, flags=re.DOTALL)
            if match:
                parsed_json = json.loads(match.group(0))

        if not isinstance(parsed_json, dict):
            return "unknown", None

        reasoning = str(parsed_json.get("reasoning") or "").strip()
        if reasoning:
            LOGGER.debug(f"Ollama reasoning for '{url}' (age={age_bucket} via {age_source}): {reasoning}")

        base_cat = _normalize_base_category(parsed_json.get("category"))
        final_category = format_final_category(base_cat, age_bucket)

        raw_tags = parsed_json.get("tags") or []
        if isinstance(raw_tags, str):
            raw_tags = [t.strip() for t in raw_tags.split(",")]
        clean_tags = []
        for t in raw_tags:
            tag = re.sub(r"[^a-z0-9_+-]+", "-", str(t).strip().lower()).strip("-")
            if tag and tag not in clean_tags:
                clean_tags.append(tag)
            if len(clean_tags) >= 5:
                break

        if final_category != "unknown" and age_bucket not in clean_tags and len(clean_tags) < 5:
            clean_tags.append(age_bucket)

        tags_str = ", ".join(clean_tags) if clean_tags else None
        return final_category, tags_str

    except Exception as e:
        LOGGER.warning(f"Ollama classification failed for '{url}' (host={OLLAMA_HOST}, model={OLLAMA_MODEL}): {type(e).__name__}: {e}")
        return "unknown", None


def classify_db_links(
    conn=None,
    limit=None,
    statuses=("active", "protected"),
    all_unclassified=None,
    since_utc=None,
):
    """
    Post-fetch pass over the SQLite `links` table: finds eligible rows where
    `category` is missing or `'unknown'`, runs Ollama classification using site
    `meta_date` (when present) with `created_at` fallback, and updates `category`,
    `tags`, and `updated_at`.
    """
    if BASE_DIR is None:
        initialize()

    if not OLLAMA_ENABLED:
        LOGGER.info("Ollama classification is disabled (OLLAMA_ENABLED=false); skipping DB classification pass.")
        return {"candidates": 0, "classified": 0, "still_unknown": 0, "errors": 0}

    sweep_all = CLASSIFY_ALL_DB if all_unclassified is None else bool(all_unclassified)

    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    summary = {
        "candidates": 0,
        "classified": 0,
        "still_unknown": 0,
        "errors": 0,
    }

    try:
        placeholders = ", ".join("?" for _ in statuses)
        sql = f"""
            SELECT id, url, title, snippet, description, source, tags, created_at
            FROM links
            WHERE status IN ({placeholders})
              AND (category IS NULL OR TRIM(category) = '' OR LOWER(category) = 'unknown')
        """
        params: list = list(statuses)

        if not sweep_all:
            cutoff = since_utc or RUN_STARTED_AT
            if cutoff:
                sql += " AND updated_at >= ?"
                params.append(cutoff)

        sql += " ORDER BY id ASC"
        if limit is not None and int(limit) > 0:
            sql += " LIMIT ?"
            params.append(int(limit))

        with DB_LOCK:
            rows = conn.execute(sql, params).fetchall()

        summary["candidates"] = len(rows)
        scope_label = "entire DB" if sweep_all else f"session since {since_utc or RUN_STARTED_AT}"
        if not rows:
            LOGGER.info(f"No unclassified links found ({scope_label}) for Ollama pass.")
            return summary

        try:
            preflight_resp = requests.get(f"{OLLAMA_HOST.rstrip('/')}/api/tags", timeout=min(5, float(OLLAMA_TIMEOUT or 5)))
            preflight_resp.raise_for_status()
        except Exception as e:
            LOGGER.warning(
                f"Ollama preflight check failed at '{OLLAMA_HOST}' ({e}); skipping DB classification pass."
            )
            return summary

        LOGGER.info(
            f"Starting Ollama DB classification pass ({scope_label}) for {len(rows)} link(s) "
            f"using '{OLLAMA_MODEL}' at '{OLLAMA_HOST}'."
        )

        def _classify_row(row_tuple):
            row_id, url, title, snippet, description, source, existing_tags, created_at = row_tuple
            meta_date = None
            for text_blob in (description, snippet):
                if text_blob:
                    m = re.search(r"\[meta_date:\s*([^\]]+)\]", text_blob)
                    if m:
                        meta_date = m.group(1).strip()
                        break

            category, tags = classify_with_ollama(
                url=url,
                title=title,
                snippet=snippet,
                description=description,
                source=source,
                meta_date=meta_date,
                created_at=created_at,
            )
            final_tags = tags or existing_tags
            return row_id, url, category, final_tags

        now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        workers = max(1, int(CLASSIFY_WORKERS))
        total_candidates = len(rows)
        completed_count = 0
        pass_started = time.monotonic()
        last_heartbeat = pass_started
        heartbeat_every_n = 25
        heartbeat_every_secs = 20.0

        consecutive_unknowns = 0
        abort_after_unknowns = 10

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_classify_row, r): r for r in rows}
            for future in concurrent.futures.as_completed(futures):
                row_id, url, *_ = futures[future]
                completed_count += 1
                try:
                    _, _, category, final_tags = future.result()
                    resolved_cat = category or "unknown"
                    with DB_LOCK:
                        with conn:
                            conn.execute(
                                """
                                UPDATE links
                                SET category = ?,
                                    tags = COALESCE(?, tags),
                                    updated_at = ?
                                WHERE id = ?
                                """,
                                (resolved_cat, final_tags, now_utc, row_id),
                            )
                    if resolved_cat != "unknown":
                        summary["classified"] += 1
                        consecutive_unknowns = 0
                    else:
                        summary["still_unknown"] += 1
                        consecutive_unknowns += 1

                    LOGGER.info(
                        f"Ollama classified ({completed_count}/{total_candidates}) id={row_id}: "
                        f"'{resolved_cat}' | tags=[{final_tags or ''}] | {url}"
                    )
                except Exception as e:
                    summary["errors"] += 1
                    consecutive_unknowns += 1
                    LOGGER.warning(
                        f"Failed classifying DB link ({completed_count}/{total_candidates}) "
                        f"id={row_id} ('{url}'): {e}"
                    )

                if consecutive_unknowns >= abort_after_unknowns:
                    LOGGER.warning(
                        f"Aborting Ollama DB pass early after {consecutive_unknowns} consecutive "
                        f"unclassified/failed items (check that '{OLLAMA_MODEL}' is pulled and Ollama is healthy)."
                    )
                    for f in futures:
                        f.cancel()
                    break

                now_mono = time.monotonic()
                due_by_count = (completed_count % heartbeat_every_n) == 0
                due_by_time = (now_mono - last_heartbeat) >= heartbeat_every_secs
                is_done = completed_count == total_candidates
                if due_by_count or due_by_time or is_done:
                    last_heartbeat = now_mono
                    elapsed = max(0.001, now_mono - pass_started)
                    rate = completed_count / elapsed
                    remaining = max(0, total_candidates - completed_count)
                    eta_secs = int(remaining / rate) if rate > 0 else 0
                    LOGGER.info(
                        f"Ollama progress: {completed_count}/{total_candidates} "
                        f"({completed_count / total_candidates * 100:.1f}%) | "
                        f"{rate:.2f} links/s | Elapsed: {elapsed:.1f}s | ETA: {eta_secs}s"
                    )

        LOGGER.info(
            f"Ollama DB pass finished: {summary['classified']} classified, "
            f"{summary['still_unknown']} still unknown, {summary['errors']} error(s) "
            f"(out of {summary['candidates']} candidate(s))."
        )
        return summary
    finally:
        if owns_conn and conn is not None:
            conn.close()


def _load_env_file(env_path_str):
    """
    Load environment variables from a .env file.
    """
    if not os.path.exists(env_path_str):
        return
    try:
        with open(env_path_str, "r", encoding="utf-8-sig") as f:
            for line in f:
                line = line.strip()

                if not line or line.startswith("#") or "=" not in line:
                    continue

                key, _, val = line.partition("=")
                key = _clean_env_value(key)
                val = _clean_env_value(val)

                if key:
                    os.environ[key] = val
    except OSError as e:
        LOGGER.warning(f"Could not read .env file '{env_path_str}': {e}")

    return


def initialize():
    """
    Initialize the URL organizer script.
    """
    global RUN_TIMESTAMP, RUN_STARTED_AT
    now_dt = datetime.datetime.now(datetime.timezone.utc)
    RUN_TIMESTAMP = now_dt.strftime("%Y%m%d%H%M%S")
    RUN_STARTED_AT = now_dt.strftime("%Y-%m-%d %H:%M:%S")

    global LOGGER, HTTP_SESSION, DB_LOCK, PUSHBULLET_API_KEY
    global BASE_DIR, LOGS_DIR, DB_PATH, ENV_FILE
    global FETCH_WORKERS, REQUEST_TIMEOUT
    global DEAD_STATUS_CODES, CAVEAT_STATUS_CODES, PROTECTED_STATUS_CODES, SUSPECT_BODY_BYTES, SNIPPET_MAX_CHARS, DEFAULT_HEADERS
    global OLLAMA_MODEL, OLLAMA_HOST, OLLAMA_ENABLED, CLASSIFY_WORKERS, CLASSIFY_ALL_DB

    BASE_DIR = pathlib.Path(os.path.dirname(os.path.abspath(__file__)))
    DB_PATH = BASE_DIR.parents[1] / "database" / "database.sqlite"
    ENV_FILE = BASE_DIR / ".env"

    config_dir = BASE_DIR / "config"
    LOGS_DIR = BASE_DIR / "logs"
    input_dir = BASE_DIR / "input"
    output_dir = BASE_DIR / "output"
    archives_dir = BASE_DIR / "archives"

    folders_to_create = [
        config_dir,
        LOGS_DIR,
        LOGS_DIR / "archives",
        input_dir,
        *[input_dir / ext for ext in ("_dump", "_txt", "_url", "html", "js", "json", "xml", "csv", "zip")],
        output_dir,
        *[output_dir / sub for sub in ("sorted", "dead", "unknown")],
        archives_dir,
        *[
            archives_dir / sub
            for sub in ("_dump", "errors", "audit_pass", "audit_fail", "audit_dead", "audit_caveat", "audit_restricted")
        ],
    ]

    logs_archive_dir = LOGS_DIR / "archives"
    logs_archive_dir.mkdir(parents=True, exist_ok=True)

    if LOGS_DIR.exists():
        for item in LOGS_DIR.iterdir():
            if item.is_file() and item.suffix.lower() in {".log", ".csv"}:
                target = logs_archive_dir / item.name
                if target.exists():
                    counter = 1
                    while (logs_archive_dir / f"{item.stem}_{counter}{item.suffix}").exists():
                        counter += 1
                    target = logs_archive_dir / f"{item.stem}_{counter}{item.suffix}"
                try:
                    shutil.move(str(item), str(target))
                except OSError as e:
                    print(f"Warning: Could not archive old log '{item.name}' to '{target}': {e}")

    for folder in folders_to_create:
        folder.mkdir(parents=True, exist_ok=True)

    FETCH_WORKERS = 16
    REQUEST_TIMEOUT = 10
    DEAD_STATUS_CODES = {404, 410}
    CAVEAT_STATUS_CODES = {500, 502, 504}
    PROTECTED_STATUS_CODES = {401, 403, 405, 429}
    SUSPECT_BODY_BYTES = 512
    SNIPPET_MAX_CHARS = 1500
    DEFAULT_HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/122.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

    DB_LOCK = threading.Lock()

    LOGGER.setLevel(logging.DEBUG)

    if not LOGGER.handlers:
        fh = logging.FileHandler(str(LOGS_DIR / f"log_{RUN_TIMESTAMP}.log"), encoding="utf-8")
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d - %(message)s"))

        ch = logging.StreamHandler()
        ch.setLevel(logging.INFO)
        ch.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))

        LOGGER.addHandler(fh)
        LOGGER.addHandler(ch)

    _load_env_file(str(ENV_FILE))
    PUSHBULLET_API_KEY = _clean_env_value(os.environ.get("PUSHBULLET_API_KEY", ""))
    OLLAMA_MODEL = _clean_env_value(os.environ.get("OLLAMA_MODEL", OLLAMA_MODEL)) or OLLAMA_MODEL
    OLLAMA_HOST = _clean_env_value(os.environ.get("OLLAMA_HOST", OLLAMA_HOST)) or OLLAMA_HOST
    OLLAMA_ENABLED = _clean_env_value(os.environ.get("OLLAMA_ENABLED", "true")).lower() not in {
        "0",
        "false",
        "no",
        "off",
    }
    CLASSIFY_ALL_DB = _clean_env_value(os.environ.get("CLASSIFY_ALL_DB", "false")).lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    try:
        CLASSIFY_WORKERS = max(1, int(_clean_env_value(os.environ.get("CLASSIFY_WORKERS", str(CLASSIFY_WORKERS)))))
    except ValueError:
        CLASSIFY_WORKERS = 2

    session = requests.Session()

    retries = urllib3.util.retry.Retry(
        total=2,
        backoff_factor=0.5,
        status_forcelist=[500, 502, 503, 504],
        raise_on_status=False,
        respect_retry_after_header=False,
    )

    adapter = requests.adapters.HTTPAdapter(
        max_retries=retries,
        pool_connections=FETCH_WORKERS * 2,
        pool_maxsize=FETCH_WORKERS * 2,
    )

    session.mount("http://", adapter)
    session.mount("https://", adapter)
    HTTP_SESSION = session

    return


def db_initialize(target_db_path=None):
    """
    Initialize the database or any data storage mechanism.
    """
    target = target_db_path or DB_PATH
    conn = sqlite3.connect(str(target), timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")

    return conn


def _upsert_url_result(conn, record):
    """
    Insert or update a link record in the Laravel `links` table.
    """
    normalized_url, reason = normalize_url(record.get("url"))
    if not normalized_url:
        raise ValueError(f"Refusing to upsert invalid URL '{record.get('url')}': {reason}")

    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "url": normalized_url,
        "title": record.get("title"),
        "category": record.get("category") or "unknown",
        "status": record.get("status") or "pending",
        "http_status": record.get("http_status"),
        "snippet": record.get("snippet"),
        "source": record.get("source"),
        "tags": record.get("tags"),
        "description": record.get("description"),
        "created_at": record.get("created_at") or now,
        "updated_at": record.get("updated_at") or now,
    }

    sql = """
    INSERT INTO links (
        url, title, category, status, http_status,
        snippet, source, tags, description, created_at, updated_at
    ) VALUES (
        :url, :title, :category, :status, :http_status,
        :snippet, :source, :tags, :description, :created_at, :updated_at
    )
    ON CONFLICT(url) DO UPDATE SET
        title = COALESCE(excluded.title, links.title),
        category = CASE
            WHEN excluded.category IS NOT NULL AND excluded.category != 'unknown'
                THEN excluded.category
            ELSE COALESCE(links.category, 'unknown')
        END,
        status = excluded.status,
        http_status = COALESCE(excluded.http_status, links.http_status),
        snippet = COALESCE(excluded.snippet, links.snippet),
        source = COALESCE(excluded.source, links.source),
        tags = COALESCE(excluded.tags, links.tags),
        description = COALESCE(excluded.description, links.description),
        updated_at = excluded.updated_at
    """
    with DB_LOCK:
        with conn:
            conn.execute(sql, payload)

    return


def process_file(file_path):
    return


def _txt(file_path):
    return


def _zip(file_path):
    return


def _json(file_path):
    return


def _extract_url_from_shortcut(file_path: pathlib.Path) -> tuple[str | None, str | None]:
    """
    Extract and normalize a URL from a `.url` shortcut file.
    """
    raw_text = ""
    try:
        raw_text = file_path.read_text(encoding="utf-8", errors="ignore")
    except OSError as e:
        msg = f"Failed reading URL file '{file_path}': {e}"
        LOGGER.warning(msg)
        return None, msg

    raw_url = None
    parser = configparser.ConfigParser(interpolation=None)
    try:
        parser.read_string(raw_text)
        for section in parser.sections():
            for key, val in parser.items(section):
                if key.lower() == "url" and val.strip():
                    raw_url = val.strip()
                    break
            if raw_url:
                break
    except configparser.Error as e:
        LOGGER.debug(f"ConfigParser fallback for '{file_path.name}': {e}")

    if not raw_url:
        line_match = re.search(r"(?im)^\s*URL\s*=\s*(.+?)\s*$", raw_text)
        if line_match:
            raw_url = line_match.group(1).strip()
        else:
            http_match = re.search(r"https?://[^\s<>\"']+", raw_text)
            if http_match:
                raw_url = http_match.group(0).strip()
            else:
                stripped = raw_text.strip()
                if stripped and "\n" not in stripped:
                    raw_url = stripped

    if not raw_url:
        return None, f"No URL entry found in '{file_path.name}'"

    normalized_url, err = normalize_url(raw_url)
    if not normalized_url:
        return None, f"Invalid URL in '{file_path.name}' ({raw_url}): {err}"

    return normalized_url, None


def _extract_meta_description(soup: bs4.BeautifulSoup) -> str | None:
    """Extract meta description or og:description if present."""
    for attrs in (
        {"name": re.compile(r"^description$", re.I)},
        {"property": re.compile(r"^og:description$", re.I)},
        {"name": re.compile(r"^twitter:description$", re.I)},
    ):
        tag = soup.find("meta", attrs=attrs)
        if tag and tag.get("content"):
            cleaned = " ".join(str(tag["content"]).split()).strip()
            if cleaned:
                return cleaned[:500]
    return None


_BLOCK_PAGE_RE = re.compile(
    r"robot check|captcha|are you a (?:human|robot)|verify (?:you are|that you are) (?:a )?human|"
    r"type the characters you see|click the button below to continue shopping|"
    r"sorry! something went wrong|access denied|attention required|just a moment|"
    r"unusual traffic|pardon our interruption|request blocked|enable javascript and cookies|"
    r"checking your browser|security check",
    re.IGNORECASE,
)


def _looks_like_block_page(title: str | None, text: str | None) -> bool:
    """True if a 200 response looks like a CAPTCHA / bot-block interstitial rather than the real page."""
    title = (title or "").strip()
    text = (text or "").strip()
    if len(text) > 5000:
        return False
    return bool(_BLOCK_PAGE_RE.search(title) or _BLOCK_PAGE_RE.search(text[:600]))


def _find_working_redirect_response(session, headers, timeout, bad_url):
    """
    A redirect chain ended in 404/410 at `bad_url`. Some sites send a malformed Location
    header (e.g. the target repeated and joined with ',%20') that a browser copes with but
    `requests` follows literally. Try the pieces of that address on their own and return the
    first open (streamed) 2xx response, or None. The caller must close the response.
    """
    pieces = [p for p in re.split(r",(?:%20|\s)+", bad_url) if p]
    if len(pieces) < 2:
        return None

    base = pieces[0]
    candidates = []
    for piece in pieces:
        cand = piece if _SCHEME_RE.match(piece) else urljoin(base, piece)
        cand_norm, _ = normalize_url(cand)
        cand = cand_norm or cand
        if cand != bad_url and cand not in candidates:
            candidates.append(cand)

    for cand in candidates:
        r = None
        try:
            r = session.get(cand, headers=headers, timeout=(5, timeout), stream=True, allow_redirects=True)
            if 200 <= r.status_code < 300:
                return r
        except requests.RequestException:
            pass
        if r is not None:
            r.close()
    return None


def _fetch_url_record(
    url: str,
    fallback_title: str | None = None,
    source_label: str = "url",
    created_at: str | None = None,
    updated_at: str | None = None,
):
    """
    Fetch a normalized URL, check liveness/metadata, extract site meta dates,
    and return a record dictionary ready for `_upsert_url_result`.
    """
    session = HTTP_SESSION or requests.Session()
    headers = DEFAULT_HEADERS or {}
    timeout = REQUEST_TIMEOUT or 10
    dead_codes = DEAD_STATUS_CODES or {404, 410}
    caveat_codes = CAVEAT_STATUS_CODES or {500, 502, 504}
    protected_codes = PROTECTED_STATUS_CODES or {401, 403, 405, 429}
    suspect_limit = SUSPECT_BODY_BYTES or 512
    snippet_limit = SNIPPET_MAX_CHARS or 1500

    LOGGER.info(f"Fetching '{url}' ({source_label})")
    deadline = time.monotonic() + 30
    resp = None
    try:
        header_attempts = [
            headers,
            dict(requests.utils.default_headers()),
            {"User-Agent": "LinkManager/1.0 (personal link organizer)"},
        ]
        blocked_statuses = {403, 429, 503}
        for attempt_no, attempt_headers in enumerate(header_attempts, start=1):
            if resp is not None:
                resp.close()
            resp = session.get(
                url,
                headers=attempt_headers,
                timeout=(5, timeout),
                stream=True,
                allow_redirects=True,
            )
            if resp.status_code not in blocked_statuses or time.monotonic() > deadline - 10:
                break
            LOGGER.info(
                f"HTTP {resp.status_code} for '{url}' with header set {attempt_no}/{len(header_attempts)}; "
                f"{'retrying with a simpler User-Agent' if attempt_no < len(header_attempts) else 'giving up'}."
            )
        final_url, _ = normalize_url(resp.url)
        effective_url = final_url or url
        status_code = resp.status_code

        base_record = {
            "url": effective_url,
            "title": fallback_title,
            "category": "unknown",
            "status": "pending",
            "http_status": status_code,
            "snippet": None,
            "description": None,
            "tags": None,
            "source": source_label,
        }
        if created_at:
            base_record["created_at"] = created_at
        if updated_at:
            base_record["updated_at"] = updated_at

        if status_code == 503:
            base_record["status"] = "protected"
            base_record["snippet"] = _build_url_context_summary(
                effective_url,
                fallback_title=fallback_title,
                reason="HTTP 503 on every request (unavailable or bot-blocked)",
            )[:snippet_limit]
            return base_record

        if status_code in dead_codes and resp.history:
            chain = " -> ".join([r.url for r in resp.history] + [resp.url])
            recovered = _find_working_redirect_response(session, headers, timeout, resp.url)
            if recovered is not None:
                LOGGER.info(f"Broken redirect for '{url}' ({chain}); using working target '{recovered.url}'")
                resp.close()
                resp = recovered
                final_url, _ = normalize_url(resp.url)
                effective_url = final_url or resp.url
                status_code = resp.status_code
                base_record["url"] = effective_url
                base_record["http_status"] = status_code
            else:
                base_record["url"] = url
                base_record["status"] = "caveat"
                base_record["snippet"] = _build_url_context_summary(
                    url,
                    fallback_title=fallback_title,
                    reason=f"HTTP {status_code} after redirect; chain: {chain}",
                )[:snippet_limit]
                LOGGER.info(f"Caveat URL (HTTP {status_code} after redirect): {url} -> {resp.url}")
                return base_record

        if status_code in dead_codes:
            try:
                preview = next(resp.iter_content(chunk_size=suspect_limit + 1), b"")
            except Exception:
                preview = b""
            LOGGER.debug(
                f"Dead URL ({status_code}, suspect_short_body={len(preview) < suspect_limit}): {effective_url}"
            )
            base_record["status"] = "dead"
            return base_record

        if status_code in caveat_codes:
            base_record["status"] = "caveat"
            base_record["snippet"] = _build_url_context_summary(
                effective_url,
                fallback_title=fallback_title,
                reason=f"HTTP {status_code} on every request (server error or blocked; re-check manually)",
            )[:snippet_limit]
            LOGGER.info(f"Caveat URL (HTTP {status_code}): {effective_url}")
            return base_record

        if status_code in protected_codes or status_code >= 400:
            base_record["status"] = "protected"
            base_record["snippet"] = _build_url_context_summary(
                effective_url,
                fallback_title=fallback_title,
                reason=f"HTTP {status_code} restricted/protected page",
            )[:snippet_limit]
            return base_record

        chunks = bytearray()
        for chunk in resp.iter_content(chunk_size=8192):
            if chunk:
                chunks.extend(chunk)
                if len(chunks) >= 250_000 or time.monotonic() > deadline:
                    break

        raw_html = bytes(chunks)
        soup = bs4.BeautifulSoup(raw_html, "html.parser")
        meta_desc = _extract_meta_description(soup)
        meta_date = extract_meta_date_utc(raw_html)

        title_str = soup.title.get_text(" ", strip=True) if soup.title else ""
        if not title_str:
            og_title = soup.find("meta", attrs={"property": re.compile(r"^og:title$", re.I)})
            if og_title and og_title.get("content"):
                title_str = str(og_title["content"]).strip()
        title = " ".join(title_str.split())[:255] or fallback_title

        for tag in soup(["script", "style", "nav", "header", "footer", "aside", "noscript"]):
            tag.decompose()

        plain_text = " ".join(soup.get_text(separator=" ", strip=True).split())

        if _looks_like_block_page(title_str, plain_text):
            LOGGER.info(f"Block/CAPTCHA page detected for '{effective_url}' (title: {title_str!r}).")
            base_record["status"] = "protected"
            base_record["snippet"] = _build_url_context_summary(
                effective_url,
                fallback_title=fallback_title,
                reason=f"Block/CAPTCHA page returned with HTTP {status_code}",
            )[:snippet_limit]
            return base_record

        if plain_text:
            snippet = plain_text[:snippet_limit]
        elif meta_desc:
            snippet = meta_desc[:snippet_limit]
        else:
            snippet = _build_url_context_summary(
                effective_url,
                fallback_title=title,
                reason="Empty or JS-rendered body",
            )[:snippet_limit]

        enriched_desc = meta_desc
        if meta_date:
            marker = f"[meta_date: {meta_date}]"
            enriched_desc = f"{meta_desc} {marker}" if meta_desc else marker

        base_record["title"] = title
        base_record["status"] = "active"
        base_record["snippet"] = snippet
        base_record["description"] = enriched_desc
        return base_record

    except (
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
        urllib3.exceptions.MaxRetryError,
        urllib3.exceptions.TimeoutError,
    ) as e:
        is_dns = _is_dns_resolution_error(e)
        if is_dns:
            LOGGER.debug(f"DNS resolution failed for '{url}' ({source_label}): {e}")
        else:
            LOGGER.warning(f"Timeout/connection issue for '{url}' ({source_label}): {e}")
        err_record = {
            "url": url,
            "title": fallback_title,
            "category": "unknown",
            "status": "dead" if is_dns else "protected",
            "http_status": None,
            "snippet": None if is_dns else _build_url_context_summary(
                url,
                fallback_title=fallback_title,
                reason=f"Connection/timeout restricted ({type(e).__name__})",
            )[:snippet_limit],
            "description": None,
            "tags": None,
            "source": source_label,
            "error": f"DNS resolution failed: {e}" if is_dns else str(e),
        }
        if created_at:
            err_record["created_at"] = created_at
        if updated_at:
            err_record["updated_at"] = updated_at
        return err_record

    except requests.RequestException as e:
        is_dns = _is_dns_resolution_error(e)
        if is_dns:
            LOGGER.debug(f"DNS resolution failed for '{url}' ({source_label}): {e}")
        else:
            LOGGER.warning(f"Request error for '{url}' ({source_label}): {e}")
        err_record = {
            "url": url,
            "title": fallback_title,
            "category": "unknown",
            "status": "dead" if is_dns else "caveat",
            "http_status": None,
            "snippet": None if is_dns else _build_url_context_summary(
                url,
                fallback_title=fallback_title,
                reason=f"Request error ({type(e).__name__}); re-check manually",
            )[:snippet_limit],
            "description": None,
            "tags": None,
            "source": source_label,
            "error": f"DNS resolution failed: {e}" if is_dns else str(e),
        }
        if created_at:
            err_record["created_at"] = created_at
        if updated_at:
            err_record["updated_at"] = updated_at
        return err_record
    finally:
        if resp is not None:
            resp.close()


def _url(file_path):
    """
    Process a single `.url` file: extract and normalize its URL, check liveness/metadata,
    extract site meta dates, and return a record dictionary ready for `_upsert_url_result`.
    """
    path = pathlib.Path(file_path)
    source_label = f"_url/{path.name}"
    fallback_title = path.stem.strip() or None

    url, extract_err = _extract_url_from_shortcut(path)
    if not url:
        return {
            "url": None,
            "title": fallback_title,
            "category": "unknown",
            "status": "error",
            "http_status": None,
            "snippet": None,
            "description": None,
            "tags": None,
            "source": source_label,
            "error": extract_err or f"No valid URL found in '{path.name}'",
        }

    return _fetch_url_record(url, fallback_title=fallback_title, source_label=source_label)


def fetch_missing_db_urls(
    conn=None,
    limit=None,
    all_rows=None,
    since_utc=None,
):
    """
    Fallback pass over SQLite `links` rows that lack usable metadata (such as
    `status = 'pending'` or missing `snippet`/`title` on unclassified rows) and
    actively fetch their URLs before classification.
    """
    if BASE_DIR is None:
        initialize()

    sweep_all = CLASSIFY_ALL_DB if all_rows is None else bool(all_rows)

    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    stats = {"candidates": 0, "fetched": 0, "errors": 0}
    try:
        sql = """
            SELECT id, url, title, snippet, source, created_at
            FROM links
            WHERE url IS NOT NULL AND TRIM(url) != ''
              AND (category IS NULL OR TRIM(category) = '' OR LOWER(category) = 'unknown')
              AND (
                  LOWER(COALESCE(status, '')) = 'pending'
                  OR snippet IS NULL OR TRIM(snippet) = ''
                  OR title IS NULL OR TRIM(title) = ''
              )
        """
        params: list = []
        if not sweep_all:
            cutoff = since_utc or RUN_STARTED_AT
            if cutoff:
                sql += " AND updated_at >= ?"
                params.append(cutoff)

        sql += " ORDER BY id ASC"
        if limit is not None and int(limit) > 0:
            sql += " LIMIT ?"
            params.append(int(limit))

        with DB_LOCK:
            rows = conn.execute(sql, params).fetchall()

        stats["candidates"] = len(rows)
        if not rows:
            LOGGER.info("No DB rows needing fallback URL fetch.")
            return stats

        LOGGER.info(f"Starting fallback URL fetch for {len(rows)} DB link(s).")

        def _fetch_row(row_tuple):
            row_id, url, title, snippet, source, created_at = row_tuple
            rec = _fetch_url_record(
                url,
                fallback_title=title,
                source_label=source or "db_fallback",
                created_at=created_at,
            )
            if snippet and not rec.get("snippet"):
                rec["snippet"] = snippet
            return row_id, url, rec

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, int(FETCH_WORKERS))) as executor:
            futures = {executor.submit(_fetch_row, r): r for r in rows}
            for future in concurrent.futures.as_completed(futures):
                row_id, url, *_ = futures[future]
                try:
                    _, _, rec = future.result()
                    if (rec.get("url") or "").strip():
                        _upsert_url_result(conn, rec)
                        stats["fetched"] += 1
                    else:
                        stats["errors"] += 1
                except Exception as e:
                    stats["errors"] += 1
                    LOGGER.warning(f"Fallback fetch failed for DB link id={row_id} ('{url}'): {e}")

        LOGGER.info(
            f"Fallback URL fetch finished: {stats['fetched']} fetched, "
            f"{stats['errors']} error(s) out of {stats['candidates']} candidate(s)."
        )
        return stats
    finally:
        if owns_conn and conn is not None:
            conn.close()


def _long_path(p):
    """Return `p` with the Windows extended-length prefix so paths over 260 chars work."""
    p = pathlib.Path(p)
    if os.name != "nt":
        return p
    s = os.path.abspath(str(p))
    if s.startswith("\\\\?\\"):
        return pathlib.Path(s)
    if s.startswith("\\\\"):
        s = "\\\\?\\UNC\\" + s[2:]
    else:
        s = "\\\\?\\" + s
    return pathlib.Path(s)


def _safe_move_file(src: pathlib.Path, dest_dir: pathlib.Path) -> pathlib.Path:
    """Move `src` into `dest_dir` (flat), appending a timestamp on name collisions."""
    src = _long_path(src)
    dest_dir = _long_path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / src.name
    if target.exists():
        stamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S%f")
        target = dest_dir / f"{src.stem}_{stamp}{src.suffix}"
    shutil.move(str(src), str(target))
    return target


def _cleanup_empty_dirs(root_dir: pathlib.Path) -> None:
    """Remove empty subdirectories inside `root_dir`, leaving `root_dir` itself intact."""
    if not root_dir.exists() or not root_dir.is_dir():
        return
    for child in sorted(root_dir.rglob("*"), key=lambda p: len(p.parts), reverse=True):
        if child.is_dir():
            try:
                child.rmdir()
            except OSError:
                pass


URL_HARD_TIMEOUT = 60


def _iter_url_results(url_files, workers, hard_timeout):
    """
    Run `_url` for each file on daemon threads and yield `(path, result_or_exception)`
    as each finishes.
    """
    results = {}
    started = {}
    sem = threading.Semaphore(max(1, workers))

    def runner(fp):
        with sem:
            started[fp] = time.monotonic()
            try:
                results[fp] = _url(fp)
            except BaseException as e:
                results[fp] = e

    thread_by_fp = {}
    for fp in url_files:
        t = threading.Thread(target=runner, args=(fp,), daemon=True)
        thread_by_fp[fp] = t
        t.start()

    pending = list(url_files)
    while pending:
        now = time.monotonic()
        for fp in list(pending):
            if fp in results:
                pending.remove(fp)
                yield fp, results[fp]
            elif fp in started and now - started[fp] > hard_timeout:
                pending.remove(fp)
                LOGGER.warning(f"Abandoning '{fp.name}': no result after {hard_timeout}s (likely DNS/network hang).")
                frame = sys._current_frames().get(thread_by_fp[fp].ident)
                if frame is not None:
                    LOGGER.warning(
                        f"Stuck thread stack for '{fp.name}':\n" + "".join(traceback.format_stack(frame))
                    )
                yield fp, {"url": None, "status": "error", "error": f"Timed out after {hard_timeout}s"}
        if pending:
            time.sleep(0.25)


def process_urls(
    files_path,
    conn=None,
    archive_dir=None,
    restricted_dir=None,
    error_dir=None,
    dead_dir=None,
    caveat_dir=None,
):
    """
    Recursively scan `files_path` for `.url` files, run `_url` concurrently,
    upsert valid records into SQLite via `_upsert_url_result`, archive files flatly,
    and remove empty subdirectories left behind.
    """
    if BASE_DIR is None:
        initialize()
    assert BASE_DIR is not None

    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    target_dir = pathlib.Path(files_path)
    pass_dest = pathlib.Path(archive_dir) if archive_dir else (BASE_DIR / "archives" / "audit_pass")
    restricted_dest = (
        pathlib.Path(restricted_dir) if restricted_dir else (BASE_DIR / "archives" / "audit_restricted")
    )
    dead_dest = pathlib.Path(dead_dir) if dead_dir else (BASE_DIR / "archives" / "audit_dead")
    caveat_dest = pathlib.Path(caveat_dir) if caveat_dir else (BASE_DIR / "archives" / "audit_caveat")
    err_dest = pathlib.Path(error_dir) if error_dir else (BASE_DIR / "archives" / "errors")

    stats = {
        "files_found": 0,
        "processed": 0,
        "active": 0,
        "protected": 0,
        "dead": 0,
        "caveat": 0,
        "errors": 0,
    }

    try:
        if not target_dir.exists() or not target_dir.is_dir():
            LOGGER.warning(f"Target directory '{target_dir}' does not exist or is not a directory.")
            return stats

        target_dir = _long_path(target_dir)
        url_files = [
            p for p in target_dir.rglob("*.url")
            if p.is_file() and p.suffix.lower() == ".url"
        ]
        stats["files_found"] = len(url_files)
        LOGGER.info(f"Found {len(url_files)} .url file(s) in '{target_dir}'.")

        if not url_files:
            _cleanup_empty_dirs(target_dir)
            return stats

        for file_path, outcome in _iter_url_results(url_files, FETCH_WORKERS, URL_HARD_TIMEOUT):
            stats["processed"] += 1

            try:
                if isinstance(outcome, BaseException):
                    raise outcome
                result = outcome or {}
                url = (result.get("url") or "").strip()
                status = (result.get("status") or "error").lower()

                if not url or status == "error":
                    stats["errors"] += 1
                    LOGGER.warning(
                        f"Archiving errored .url file '{file_path.name}': "
                        f"{result.get('error') or 'missing URL'}"
                    )
                    _safe_move_file(file_path, err_dest)
                    continue

                _upsert_url_result(conn, result)

                if status == "active":
                    stats["active"] += 1
                    _safe_move_file(file_path, pass_dest)
                elif status == "protected":
                    stats["protected"] += 1
                    _safe_move_file(file_path, restricted_dest)
                elif status == "dead":
                    stats["dead"] += 1
                    _safe_move_file(file_path, dead_dest)
                elif status == "caveat":
                    stats["caveat"] += 1
                    _safe_move_file(file_path, caveat_dest)
                else:
                    stats["errors"] += 1
                    _safe_move_file(file_path, err_dest)

            except Exception as e:
                stats["errors"] += 1
                LOGGER.error(f"Unhandled error processing '{file_path.name}': {e}")
                if file_path.exists():
                    _safe_move_file(file_path, err_dest)

        _cleanup_empty_dirs(target_dir)
        return stats
    finally:
        if owns_conn and conn is not None:
            conn.close()


def process_files(file_paths, conn=None):
    """
    Process `.url` files in `input/_url` (and route any other files in `input`
    to `output/unknown` until their specific handlers are implemented).
    """
    if BASE_DIR is None:
        initialize()
    assert BASE_DIR is not None

    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    summary = {
        "active_urls": 0,
        "protected_urls": 0,
        "dead_urls": 0,
        "caveat_urls": 0,
        "unknown_files": 0,
        "errors": 0,
        "total_processed": 0,
        "total_skipped": 0,
        "total_failed": 0,
        "total_success": 0,
    }

    input_root = BASE_DIR / "input"
    url_dir = input_root / "_url"
    unknown_dir = BASE_DIR / "output" / "unknown"
    audit_pass_dir = BASE_DIR / "archives" / "audit_pass"
    audit_restricted_dir = BASE_DIR / "archives" / "audit_restricted"
    audit_dead_dir = BASE_DIR / "archives" / "audit_dead"
    audit_caveat_dir = BASE_DIR / "archives" / "audit_caveat"
    error_archive_dir = BASE_DIR / "archives" / "errors"

    try:
        url_stats = process_urls(
            url_dir,
            conn=conn,
            archive_dir=audit_pass_dir,
            restricted_dir=audit_restricted_dir,
            error_dir=error_archive_dir,
            dead_dir=audit_dead_dir,
            caveat_dir=audit_caveat_dir,
        )

        summary["active_urls"] += url_stats["active"]
        summary["protected_urls"] += url_stats["protected"]
        summary["dead_urls"] += url_stats["dead"]
        summary["caveat_urls"] += url_stats["caveat"]
        summary["errors"] += url_stats["errors"]
        summary["total_processed"] += url_stats["processed"]
        summary["total_success"] += max(0, url_stats["processed"] - url_stats["errors"])
        summary["total_failed"] += url_stats["errors"]

        candidate_others = []
        if file_paths:
            for p in file_paths:
                path_obj = pathlib.Path(p)
                if path_obj.is_file() and path_obj.suffix.lower() != ".url":
                    candidate_others.append(path_obj)
        elif input_root.exists():
            for p in input_root.rglob("*"):
                if not p.is_file():
                    continue
                if p.parent == url_dir and p.suffix.lower() == ".url":
                    continue
                if p.suffix.lower() != ".url":
                    candidate_others.append(p)

        for other_file in candidate_others:
            if not other_file.exists():
                continue
            summary["total_processed"] += 1
            summary["unknown_files"] += 1
            summary["total_skipped"] += 1
            _safe_move_file(other_file, unknown_dir)
            LOGGER.info(f"Moved unhandled file '{other_file.name}' to '{unknown_dir}'.")

        return summary
    finally:
        if owns_conn and conn is not None:
            conn.close()


def _push_timestamp_to_utc_str(push, keys=("created", "modified")):
    for key in keys:
        ts = push.get(key)
        if ts is not None:
            try:
                dt = datetime.datetime.fromtimestamp(float(ts), tz=datetime.timezone.utc)
                return dt.strftime("%Y-%m-%d %H:%M:%S")
            except (ValueError, TypeError, OSError):
                continue
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _request_with_rate_limit_retry(method, url, max_retries=5, **kwargs):
    clean_url = _clean_env_value(url)
    for attempt in range(max_retries):
        resp = HTTP_SESSION.request(method, clean_url, **kwargs)
        if resp.status_code != 429:
            return resp
        retry_after = resp.headers.get("Retry-After")
        try:
            sleep_for = max(1.0, float(retry_after))
        except (TypeError, ValueError):
            sleep_for = min(30.0, 1.5 * (2 ** attempt))
        LOGGER.warning(
            f"Pushbullet rate limit (429) on {method} {clean_url}; sleeping {sleep_for:.1f}s "
            f"(attempt {attempt + 1}/{max_retries})."
        )
        time.sleep(sleep_for)
    return resp


def _fetch_pushbullet_pushes(cursor=None, batch_size=500, active=None):
    token = _clean_env_value(PUSHBULLET_API_KEY)
    if not token:
        LOGGER.warning("PUSHBULLET_API_KEY is not set; skipping Pushbullet fetch.")
        return [], None

    pushbullet_api_base = "[https://api.pushbullet.com/v2/pushes](https://api.pushbullet.com/v2/pushes)"
    headers = {"Access-Token": token}
    safe_limit = max(1, min(int(batch_size), 500))
    params = {"limit": safe_limit}
    if active in ("true", "false"):
        params["active"] = active
    if cursor:
        params["cursor"] = _clean_env_value(cursor)

    resp = _request_with_rate_limit_retry(
        "GET",
        pushbullet_api_base,
        headers=headers,
        params=params,
        timeout=REQUEST_TIMEOUT,
    )
    resp.raise_for_status()
    data = resp.json()

    pushes = data.get("pushes", [])
    next_cursor = data.get("cursor") or None
    return pushes, next_cursor


def process_pushbullet(
    conn=None,
    batch_size=500,
    active="true",
    delete_delay=0.05,
    batch_delay=0.5,
    max_batches=None,
    max_empty_link_batches=3,
):
    pushbullet_api_base = "[https://api.pushbullet.com/v2/pushes](https://api.pushbullet.com/v2/pushes)"
    token = _clean_env_value(PUSHBULLET_API_KEY)

    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    summary = {
        "batches": 0,
        "total_seen": 0,
        "links_stored": 0,
        "removed": 0,
        "skipped": 0,
        "errors": 0,
    }
    cursor = None
    empty_link_batches = 0

    try:
        while True:
            if max_batches is not None and summary["batches"] >= max_batches:
                LOGGER.info(f"Pushbullet reached max_batches ({max_batches}); stopping.")
                break

            pushes, next_cursor = _fetch_pushbullet_pushes(
                cursor=cursor,
                batch_size=batch_size,
                active=active,
            )
            summary["batches"] += 1
            summary["total_seen"] += len(pushes)

            if not pushes:
                LOGGER.info(f"Pushbullet batch {summary['batches']}: 0 pushes returned; done.")
                break

            batch_stored = 0
            batch_removed = 0
            batch_skipped = 0

            LOGGER.info(f"Pushbullet batch {summary['batches']}: fetched {len(pushes)} push(es).")

            for push in pushes:
                raw_url = (push.get("url") or "").strip()
                if not raw_url:
                    summary["skipped"] += 1
                    batch_skipped += 1
                    continue

                url, norm_err = normalize_url(raw_url)
                if not url:
                    LOGGER.warning(f"Skipping invalid Pushbullet URL '{raw_url}': {norm_err}")
                    summary["skipped"] += 1
                    batch_skipped += 1
                    summary["errors"] += 1
                    continue

                title = (push.get("title") or push.get("body") or "").strip() or None
                snippet_text = (push.get("body") or "").strip() or None
                iden = _clean_env_value(str(push.get("iden") or ""))
                created_ts = _push_timestamp_to_utc_str(push, ("created", "modified"))
                modified_ts = _push_timestamp_to_utc_str(push, ("modified", "created"))

                fetched = _fetch_url_record(
                    url,
                    fallback_title=title,
                    source_label="pushbullet",
                    created_at=created_ts,
                    updated_at=modified_ts,
                )
                record = {
                    **fetched,
                    "title": fetched.get("title") or title,
                    "snippet": fetched.get("snippet") or snippet_text,
                    "source": "pushbullet",
                    "created_at": created_ts,
                    "updated_at": modified_ts,
                }

                try:
                    _upsert_url_result(conn, record)
                    summary["links_stored"] += 1
                    batch_stored += 1
                except sqlite3.Error as e:
                    LOGGER.error(f"DB error storing Pushbullet link '{url}': {e}")
                    summary["errors"] += 1
                    continue

                if iden:
                    try:
                        del_resp = _request_with_rate_limit_retry(
                            "DELETE",
                            f"{pushbullet_api_base}/{iden}",
                            headers={"Access-Token": token},
                            timeout=REQUEST_TIMEOUT,
                        )
                        del_resp.raise_for_status()
                        summary["removed"] += 1
                        batch_removed += 1
                        if delete_delay > 0:
                            time.sleep(delete_delay)
                    except requests.RequestException as e:
                        LOGGER.error(f"Failed to remove Pushbullet push '{iden}': {e}")
                        summary["errors"] += 1
                else:
                    LOGGER.warning(f"Pushbullet link '{url}' missing 'iden'; stored in DB but could not remove.")
                    summary["errors"] += 1

            LOGGER.info(
                f"Pushbullet batch {summary['batches']} finished | "
                f"Stored: {batch_stored} | Removed: {batch_removed} | Skipped: {batch_skipped}"
            )

            if batch_stored == 0:
                empty_link_batches += 1
                if max_empty_link_batches and empty_link_batches >= max_empty_link_batches:
                    LOGGER.info(
                        f"Pushbullet stopped after {empty_link_batches} consecutive batch(es) with 0 new links."
                    )
                    break
            else:
                empty_link_batches = 0

            if not next_cursor:
                break
            cursor = next_cursor

            if batch_delay > 0:
                time.sleep(batch_delay)

        LOGGER.info(
            f"Pushbullet complete across {summary['batches']} batch(es): "
            f"{summary['links_stored']} link(s) stored, {summary['removed']} removed, "
            f"{summary['skipped']} skipped, {summary['errors']} error(s) "
            f"(out of {summary['total_seen']} push(es))."
        )
        return summary

    except requests.RequestException as e:
        LOGGER.error(f"Pushbullet API error during batch {summary['batches']}: {e}")
        summary["errors"] += 1
        return summary
    finally:
        if owns_conn and conn is not None:
            conn.close()


def _parse_cli_args(argv=None):
    import argparse

    parser = argparse.ArgumentParser(description="Organize, audit, and classify URLs.")
    parser.add_argument(
        "--all-db",
        action="store_true",
        help="Run Ollama classification across all unclassified rows in the database, not just this session.",
    )
    parser.add_argument(
        "--classify-only",
        action="store_true",
        help="Skip Pushbullet and file ingestion and only run the Ollama DB classification pass.",
    )
    args, _ = parser.parse_known_args(argv)
    return args


def main(argv=None):
    """
    Main function to execute the URL organizer script:
      1. Sync Pushbullet links into SQLite (including fetching URLs)
      2. Process local files (.url shortcuts -> DB + archives)
      3. Run fallback fetch for DB rows missing usable metadata
      4. Run Ollama classification pass (session-only by default, or full DB with --all-db)
    """
    args = _parse_cli_args(argv)
    initialize()
    conn = db_initialize()

    try:
        if not args.classify_only:
            summary1 = process_pushbullet(conn=conn, batch_size=200, active="true")
            LOGGER.info(f"Pushbullet processing summary: {summary1}")

            summary2 = process_files(file_paths=[], conn=conn)
            LOGGER.info(f"File processing summary: {summary2}")

        fetch_stats = fetch_missing_db_urls(
            conn=conn,
            all_rows=True if args.all_db else None,
        )
        LOGGER.info(f"Fallback DB URL fetch summary: {fetch_stats}")

        summary3 = classify_db_links(
            conn=conn,
            all_unclassified=True if args.all_db else None,
        )
        LOGGER.info(f"Ollama DB classification summary: {summary3}")

    finally:
        if conn is not None:
            conn.close()
            LOGGER.info("Database connection closed.")

    return

# main
if __name__ == "__main__":
    main()