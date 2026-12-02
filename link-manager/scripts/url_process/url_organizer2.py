import argparse
import configparser
import csv
import datetime
import html
import logging
import os
import pathlib
import re
import shutil
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse, urlsplit

import bs4
import ollama
import requests
from requests.adapters import HTTPAdapter
from urllib3.exceptions import MaxRetryError, TimeoutError as urllib3_TimeoutError
from urllib3.util.retry import Retry

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ==================== CONFIGURATION ====================
BASE_DIR: pathlib.Path | None = None
INPUT_URL_DIR: pathlib.Path | None = None
LOGS_DIR: pathlib.Path | None = None
ARCHIVES_DIR: pathlib.Path | None = None
OUTPUT_DIR: pathlib.Path | None = None
SORTED_DIR: pathlib.Path | None = None
DEAD_LINK_DIR: pathlib.Path | None = None
UNKNOWN_DIR: pathlib.Path | None = None
PUSHBULLET_IMPORT_DIR: pathlib.Path | None = None
PUSHBULLET_ARCHIVE_DIR: pathlib.Path | None = None
DB_PATH: pathlib.Path | None = None
LOG_FILE: pathlib.Path | None = None
DEAD_LINK_AUDIT_FILE: pathlib.Path | None = None

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://127.0.0.1:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")
OLLAMA_TIMEOUT = float(os.getenv("OLLAMA_TIMEOUT", "60"))
PUSHBULLET_API_KEY = os.getenv("PUSHBULLET_API_KEY", "").strip()
PUSHBULLET_API_BASE = "https://api.pushbullet.com/v2/pushes"

REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "12"))
FETCH_WORKERS = int(os.getenv("FETCH_WORKERS", "12"))
CLASSIFY_WORKERS = int(os.getenv("CLASSIFY_WORKERS", "2"))
CLASSIFY_ALL_DB = os.getenv("CLASSIFY_ALL_DB", "false").strip().lower() in {"1", "true", "yes"}
SUSPECT_BODY_BYTES = 512

DEAD_STATUS_CODES = {404, 410, 500, 502, 503, 504}
PROTECTED_STATUS_CODES = {401, 403, 405, 429, 999}

# Domain-ordered categories (most specific to least specific)
CATEGORIES = [
    "news artificial intelligence",
    "news medical",
    "programming",
    "cybersecurity",
    "data science & ai",
    "devops & cloud",
    "web development",
    "finance & investing",
    "cryptocurrency",
    "gaming",
    "shopping & deals",
    "hardware & gadgets",
    "science & space",
    "health & fitness",
    "education & learning",
    "news & politics",
    "entertainment & media",
    "productivity & tools",
    "career & jobs",
    "reference & documentation",
    "personal & misc",
    "unknown",
]

FEW_SHOT_EXAMPLES = [
    {
        "title": "OpenAI Releases New Reasoning Model Benchmark",
        "url": "openai.com/index/reasoning-benchmark",
        "snippet": "Evaluations and safety findings for the latest artificial intelligence model release.",
        "category": "news artificial intelligence",
    },
    {
        "title": "New Clinical Trial Results for Type 2 Diabetes Therapy",
        "url": "nejm.org/doi/full/clinical-trial-t2d",
        "snippet": "Peer-reviewed medical study reporting phase 3 outcomes and patient safety metrics.",
        "category": "news medical",
    },
    {
        "title": "MDN Web Docs: Array.prototype.map()",
        "url": "developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Array/map",
        "snippet": "Reference documentation and examples for JavaScript array methods.",
        "category": "programming",
    },
    {
        "title": "Best Roth IRA Accounts for 2026",
        "url": "investopedia.com/best-roth-ira-accounts",
        "snippet": "Compare top retirement accounts by fees, minimums, and investment options.",
        "category": "finance & investing",
    },
    {
        "title": "Patch Notes: Season Update & Balance Changes",
        "url": "wowhead.com/news/patch-notes",
        "snippet": "Video game patch notes covering gameplay tuning and bug fixes.",
        "category": "gaming",
    },
    {
        "title": "Logitech MX Master Wireless Mouse Deal",
        "url": "amazon.com/dp/B0EXAMPLE",
        "snippet": "Product listing, specifications, and customer reviews.",
        "category": "shopping & deals",
    },
]

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

FALLBACK_USER_AGENTS = [
    DEFAULT_HEADERS["User-Agent"],
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "curl/8.6.0",
]

_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")
_DOMAIN_LIKE_RE = re.compile(r"^(?:[a-zA-Z0-9-]+\.)+[a-zA-Z]{2,}(?:/.*)?$")
_META_DATE_RE = re.compile(r"\[meta_date:\s*([^\]]+)\]", re.IGNORECASE)

LOGGER = logging.getLogger("URLOrganizer2")
DB_LOCK = threading.Lock()
AUDIT_LOCK = threading.Lock()
RUN_STARTED_AT = ""
http_session: requests.Session | None = None


def _clean_env_value(val: str) -> str:
    s = (val or "").strip()
    if len(s) >= 2 and ((s[0] == s[-1] == '"') or (s[0] == s[-1] == "'")):
        s = s[1:-1].strip()
    return s


def _normalize_ollama_host(raw_host: str | None) -> str:
    """Normalize OLLAMA_HOST into a client-connectable HTTP(S) URL."""
    val = _clean_env_value(raw_host or "")
    if not val:
        return "http://127.0.0.1:11434"
    if not _SCHEME_RE.match(val):
        val = f"http://{val}"
    parsed = urlparse(val)
    host = (parsed.hostname or "127.0.0.1").strip().lower()
    if host in {"0.0.0.0", "localhost"}:
        host = "127.0.0.1"
    port = parsed.port or 11434
    scheme = (parsed.scheme or "http").lower()
    if scheme not in {"http", "https"}:
        scheme = "http"
    return f"{scheme}://{host}:{port}"


def prepare_candidate_url(raw_value: str) -> tuple[str, str]:
    """
    Classify and normalize a raw DB/shortcut/push string before fetching.
    Returns (bucket, normalized_value) where bucket is one of:
      - 'http': ready for HTTP(S) fetcher
      - 'non_http': valid scheme other than http/https (e.g., file://, twitch://)
      - 'local_file': relative local file path (e.g., files/...)
      - 'invalid': empty, non-URL label/topic, or malformed string
    """
    if not raw_value:
        return ("invalid", "")

    cleaned = html.unescape(str(raw_value)).strip().strip("<>\"'")
    if not cleaned:
        return ("invalid", "")

    parsed = urlsplit(cleaned)
    scheme = (parsed.scheme or "").lower()

    if scheme in ("http", "https"):
        if not parsed.netloc:
            return ("invalid", cleaned)
        return ("http", cleaned)

    if scheme:
        return ("non_http", cleaned)

    if cleaned.startswith("files/") or cleaned.startswith("./files/"):
        return ("local_file", cleaned)

    if _DOMAIN_LIKE_RE.match(cleaned) and " " not in cleaned:
        return ("http", f"https://{cleaned}")

    return ("invalid", cleaned)


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def create_resilient_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=2,
        backoff_factor=0.4,
        status_forcelist=[502, 504],
        allowed_methods=["GET", "HEAD"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        max_retries=retries,
        pool_connections=max(16, FETCH_WORKERS * 2),
        pool_maxsize=max(16, FETCH_WORKERS * 2),
    )
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def initialize(base_dir: pathlib.Path | None = None) -> None:
    """Initialize directories, logging, HTTP session, and normalized runtime config."""
    global BASE_DIR, INPUT_URL_DIR, LOGS_DIR, ARCHIVES_DIR, OUTPUT_DIR
    global SORTED_DIR, DEAD_LINK_DIR, UNKNOWN_DIR
    global PUSHBULLET_IMPORT_DIR, PUSHBULLET_ARCHIVE_DIR
    global DB_PATH, LOG_FILE, DEAD_LINK_AUDIT_FILE
    global OLLAMA_HOST, PUSHBULLET_API_KEY, RUN_STARTED_AT, http_session

    script_dir = pathlib.Path(__file__).resolve().parent
    BASE_DIR = (base_dir or script_dir).resolve()

    INPUT_URL_DIR = BASE_DIR / "input_url"
    LOGS_DIR = BASE_DIR / "logs"
    ARCHIVES_DIR = BASE_DIR / "archives"
    OUTPUT_DIR = BASE_DIR / "output"
    SORTED_DIR = OUTPUT_DIR / "sorted"
    DEAD_LINK_DIR = OUTPUT_DIR / "dead"
    UNKNOWN_DIR = OUTPUT_DIR / "unknown"
    PUSHBULLET_IMPORT_DIR = ARCHIVES_DIR / "pushbullet_exports_to_import"
    PUSHBULLET_ARCHIVE_DIR = ARCHIVES_DIR / "pushbullet_exports_archive"
    DB_PATH = BASE_DIR / "database.sqlite"
    LOG_FILE = LOGS_DIR / "url_organizer2.log"
    DEAD_LINK_AUDIT_FILE = LOGS_DIR / "dead_link_audit.csv"

    for directory in (
        INPUT_URL_DIR,
        LOGS_DIR,
        ARCHIVES_DIR,
        OUTPUT_DIR,
        SORTED_DIR,
        DEAD_LINK_DIR,
        UNKNOWN_DIR,
        PUSHBULLET_IMPORT_DIR,
        PUSHBULLET_ARCHIVE_DIR,
    ):
        directory.mkdir(parents=True, exist_ok=True)

    OLLAMA_HOST = _normalize_ollama_host(os.getenv("OLLAMA_HOST", OLLAMA_HOST))
    PUSHBULLET_API_KEY = _clean_env_value(os.getenv("PUSHBULLET_API_KEY", PUSHBULLET_API_KEY))
    RUN_STARTED_AT = _utc_now_iso()

    LOGGER.setLevel(logging.DEBUG)
    LOGGER.handlers.clear()

    fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d - %(message)s")
    )

    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))

    LOGGER.addHandler(fh)
    LOGGER.addHandler(ch)

    if not DEAD_LINK_AUDIT_FILE.exists():
        with AUDIT_LOCK:
            with open(DEAD_LINK_AUDIT_FILE, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(
                    ["timestamp", "source_label", "url", "http_status", "body_bytes", "suspect", "note"]
                )

    http_session = create_resilient_session()


def db_initialize(db_path: pathlib.Path | None = None) -> sqlite3.Connection:
    """Initialize SQLite database and return an open connection."""
    if DB_PATH is None:
        initialize()
    target = db_path or DB_PATH
    conn = sqlite3.connect(str(target), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS links (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT UNIQUE NOT NULL,
                title TEXT DEFAULT "",
                snippet TEXT DEFAULT "",
                description TEXT DEFAULT "",
                source TEXT DEFAULT "",
                tags TEXT DEFAULT "",
                status TEXT DEFAULT "pending",
                http_status TEXT DEFAULT "",
                category TEXT DEFAULT "",
                created_at TEXT DEFAULT "",
                updated_at TEXT DEFAULT ""
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_links_status ON links(status)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_links_category ON links(category)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_links_updated_at ON links(updated_at)")
        conn.commit()
    return conn


def _append_dead_audit(
    source_label: str,
    url: str,
    http_status: str | int | None,
    body_bytes: int,
    suspect: bool,
    note: str = "",
) -> None:
    if DEAD_LINK_AUDIT_FILE is None:
        return
    with AUDIT_LOCK:
        with open(DEAD_LINK_AUDIT_FILE, "a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    _utc_now_iso(),
                    source_label,
                    url,
                    "" if http_status is None else str(http_status),
                    int(body_bytes),
                    "YES" if suspect else "",
                    note,
                ]
            )


def _extract_meta_date(soup: bs4.BeautifulSoup) -> str:
    meta_selectors = [
        {"name": "article:published_time"},
        {"property": "article:published_time"},
        {"property": "og:updated_time"},
        {"name": "date"},
        {"name": "dc.date"},
        {"name": "dc.date.issued"},
        {"name": "pubdate"},
        {"name": "publish-date"},
    ]
    for attrs in meta_selectors:
        tag = soup.find("meta", attrs=attrs)
        if tag and tag.get("content"):
            val = html.unescape(str(tag["content"])).strip()
            if val:
                return val[:40]
    return ""


def _fetch_url_record(
    raw_url: str,
    fallback_title: str = "",
    source_label: str = "url_file",
    created_at: str | None = None,
    updated_at: str | None = None,
) -> dict:
    """
    Shared HTTP fetch + metadata extractor used by .url files, Pushbullet ingestion,
    and the fetch_missing_db_urls() fallback pass.
    """
    global http_session
    if http_session is None:
        http_session = create_resilient_session()

    now_iso = _utc_now_iso()
    created_val = created_at or now_iso
    updated_val = updated_at or now_iso
    clean_fallback_title = html.unescape(fallback_title or "").strip()

    bucket, normalized_url = prepare_candidate_url(raw_url)
    target_url = normalized_url or html.unescape(raw_url or "").strip()

    base_record = {
        "url": target_url,
        "title": clean_fallback_title,
        "snippet": "",
        "description": "",
        "source": source_label,
        "tags": "",
        "status": "error",
        "http_status": "",
        "category": "",
        "created_at": created_val,
        "updated_at": updated_val,
        "suspect_short_body": False,
        "final_url": target_url,
    }

    if bucket != "http":
        reason = f"Pre-filter ({bucket}) for '{raw_url}'"
        LOGGER.warning(f"Skipping HTTP fetch [{source_label}]: {reason}")
        base_record["status"] = "skipped" if bucket in {"non_http", "local_file"} else "invalid"
        base_record["http_status"] = bucket.upper()
        base_record["description"] = reason
        base_record["title"] = clean_fallback_title or target_url
        return base_record

    parsed = urlparse(target_url)
    LOGGER.debug(f"Fetching [{source_label}]: {target_url}")

    last_exc: Exception | None = None
    for attempt_idx, ua in enumerate(FALLBACK_USER_AGENTS, start=1):
        headers = {**DEFAULT_HEADERS, "User-Agent": ua}
        try:
            resp = http_session.get(
                target_url,
                headers=headers,
                timeout=REQUEST_TIMEOUT,
                stream=True,
                allow_redirects=True,
            )
            status_code = resp.status_code
            final_url = resp.url or target_url
            redirected_host_changed = (
                urlparse(final_url).netloc.lower() != parsed.netloc.lower()
            )

            body_buf = bytearray()
            for chunk in resp.iter_content(chunk_size=4096):
                if not chunk:
                    continue
                body_buf.extend(chunk)
                if len(body_buf) >= 262_144:
                    break

            body_bytes = len(body_buf)
            suspect_short = body_bytes < SUSPECT_BODY_BYTES

            if status_code in DEAD_STATUS_CODES:
                is_caveat = redirected_host_changed or (
                    final_url.rstrip("/") != target_url.rstrip("/")
                )
                status_label = "caveat" if is_caveat else "dead"
                _append_dead_audit(
                    source_label,
                    target_url,
                    status_code,
                    body_bytes,
                    suspect_short,
                    note=f"final_url={final_url}",
                )
                LOGGER.warning(
                    f"{status_label.capitalize()} URL ({status_code}, {body_bytes}B, "
                    f"suspect_short_body={suspect_short}): {target_url} -> {final_url}"
                )
                base_record.update(
                    {
                        "status": status_label,
                        "http_status": str(status_code),
                        "title": clean_fallback_title or parsed.netloc,
                        "description": f"HTTP {status_code} (final_url={final_url})",
                        "suspect_short_body": suspect_short,
                        "final_url": final_url,
                    }
                )
                return base_record

            if status_code in PROTECTED_STATUS_CODES:
                if attempt_idx < len(FALLBACK_USER_AGENTS) and status_code in {403, 429}:
                    LOGGER.debug(
                        f"Retrying {target_url} ({attempt_idx}/{len(FALLBACK_USER_AGENTS)}) after HTTP {status_code}"
                    )
                    continue
                LOGGER.warning(f"Protected URL ({status_code}): {target_url}")
                base_record.update(
                    {
                        "status": "protected",
                        "http_status": str(status_code),
                        "title": clean_fallback_title or parsed.netloc,
                        "snippet": f"Protected/blocked page on {parsed.netloc}",
                        "description": f"HTTP {status_code}",
                        "final_url": final_url,
                    }
                )
                return base_record

            soup = bs4.BeautifulSoup(bytes(body_buf), "html.parser")
            meta_date = _extract_meta_date(soup)

            meta_desc_tag = soup.find("meta", attrs={"name": "description"}) or soup.find(
                "meta", attrs={"property": "og:description"}
            )
            meta_desc = ""
            if meta_desc_tag and meta_desc_tag.get("content"):
                meta_desc = " ".join(html.unescape(str(meta_desc_tag["content"])).split())[:400]

            page_title = ""
            if soup.title and soup.title.string:
                page_title = " ".join(html.unescape(soup.title.string).split())
            if not page_title:
                og_title = soup.find("meta", attrs={"property": "og:title"})
                if og_title and og_title.get("content"):
                    page_title = " ".join(html.unescape(str(og_title["content"])).split())

            for bad in soup(["script", "style", "noscript", "svg"]):
                bad.decompose()

            visible_text = " ".join(html.unescape(soup.get_text(separator=" ")).split())
            snippet = visible_text[:1200] if visible_text else meta_desc

            desc_parts = []
            if meta_desc:
                desc_parts.append(meta_desc)
            if meta_date:
                desc_parts.append(f"[meta_date: {meta_date}]")
            if redirected_host_changed:
                desc_parts.append(f"[redirected_to: {final_url}]")

            status_label = "caveat" if redirected_host_changed else "active"
            base_record.update(
                {
                    "status": status_label,
                    "http_status": str(status_code),
                    "title": page_title or clean_fallback_title or parsed.netloc,
                    "snippet": snippet,
                    "description": " ".join(desc_parts)[:600],
                    "final_url": final_url,
                }
            )
            return base_record

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            MaxRetryError,
            urllib3_TimeoutError,
        ) as exc:
            last_exc = exc
            if attempt_idx < len(FALLBACK_USER_AGENTS):
                LOGGER.debug(
                    f"Retry {attempt_idx}/{len(FALLBACK_USER_AGENTS)} for {target_url} after {type(exc).__name__}"
                )
                continue
            LOGGER.warning(
                f"Network/DNS error for {target_url} ({type(exc).__name__}: {exc}); marking protected."
            )
            base_record.update(
                {
                    "status": "protected",
                    "http_status": type(exc).__name__,
                    "title": clean_fallback_title or parsed.netloc,
                    "snippet": f"Domain: {parsed.netloc}",
                    "description": f"{type(exc).__name__}: {exc}"[:300],
                }
            )
            return base_record

        except requests.RequestException as exc:
            last_exc = exc
            LOGGER.warning(f"Request error for {target_url}: {exc}")
            base_record.update(
                {
                    "status": "error",
                    "http_status": "REQUEST_EXCEPTION",
                    "title": clean_fallback_title or parsed.netloc,
                    "description": str(exc)[:300],
                }
            )
            return base_record

    base_record["status"] = "error"
    base_record["http_status"] = "EXHAUSTED"
    base_record["description"] = str(last_exc)[:300] if last_exc else "Fetch failed"
    return base_record


def _extract_url_from_shortcut(file_path: pathlib.Path) -> tuple[str, str]:
    """Extract (url, fallback_title) from a .url file."""
    fallback_title = file_path.stem
    try:
        raw_bytes = file_path.read_bytes()
        for enc in ("utf-8-sig", "utf-8", "utf-16", "cp1252", "latin-1"):
            try:
                text = raw_bytes.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        else:
            text = raw_bytes.decode("utf-8", errors="ignore")

        parser = configparser.RawConfigParser(interpolation=None)
        parser.read_string(text)
        if parser.has_section("InternetShortcut") and parser.has_option("InternetShortcut", "URL"):
            url_val = parser.get("InternetShortcut", "URL").strip()
            if url_val:
                return url_val, fallback_title

        for line in text.splitlines():
            s = line.strip()
            if s.lower().startswith("url="):
                return s.split("=", 1)[1].strip(), fallback_title

        match = re.search(r'https?://[^\s<>"]+', text)
        if match:
            return match.group(0).strip(), fallback_title
    except Exception as exc:
        LOGGER.debug(f"Shortcut parse fallback for {file_path.name}: {exc}")

    return "", fallback_title


def _upsert_url_result(conn: sqlite3.Connection, record: dict) -> None:
    """Insert or update a fetched URL record in the SQLite `links` table."""
    url = (record.get("url") or "").strip()
    if not url:
        return
    now_iso = _utc_now_iso()
    created_at = record.get("created_at") or now_iso
    updated_at = record.get("updated_at") or now_iso

    with DB_LOCK:
        conn.execute(
            """
            INSERT INTO links (
                url, title, snippet, description, source, tags,
                status, http_status, category, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                title = CASE
                    WHEN excluded.title != "" THEN excluded.title
                    ELSE links.title
                END,
                snippet = CASE
                    WHEN excluded.snippet != "" THEN excluded.snippet
                    ELSE links.snippet
                END,
                description = CASE
                    WHEN excluded.description != "" THEN excluded.description
                    ELSE links.description
                END,
                source = CASE
                    WHEN excluded.source != "" THEN excluded.source
                    ELSE links.source
                END,
                tags = CASE
                    WHEN excluded.tags != "" THEN excluded.tags
                    ELSE links.tags
                END,
                status = excluded.status,
                http_status = excluded.http_status,
                category = CASE
                    WHEN excluded.category != "" THEN excluded.category
                    ELSE links.category
                END,
                updated_at = excluded.updated_at
            """,
            (
                url,
                record.get("title", ""),
                record.get("snippet", ""),
                record.get("description", ""),
                record.get("source", ""),
                record.get("tags", ""),
                record.get("status", "pending"),
                str(record.get("http_status", "")),
                record.get("category", ""),
                created_at,
                updated_at,
            ),
        )
        conn.commit()


def _safe_move_file(
    src: pathlib.Path,
    dst_dir: pathlib.Path,
    rel_subpath: pathlib.Path | None = None,
) -> pathlib.Path:
    target_folder = dst_dir / rel_subpath if rel_subpath and str(rel_subpath) != "." else dst_dir
    target_folder.mkdir(parents=True, exist_ok=True)
    candidate = target_folder / src.name
    if candidate.resolve() == src.resolve():
        return candidate
    if candidate.exists():
        stem, suffix = src.stem, src.suffix
        idx = 1
        while True:
            alt = target_folder / f"{stem}_{idx}{suffix}"
            if not alt.exists():
                candidate = alt
                break
            idx += 1
    shutil.move(str(src), str(candidate))
    return candidate


def process_files(
    conn: sqlite3.Connection | None = None,
    input_dir: pathlib.Path | None = None,
) -> dict:
    """Scan .url files recursively under input_url, fetch metadata, store in DB, and move files."""
    if INPUT_URL_DIR is None:
        initialize()

    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    root = input_dir or INPUT_URL_DIR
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

    try:
        shortcut_files = sorted(p for p in root.rglob("*.url") if p.is_file())
        LOGGER.info(f"Found {len(shortcut_files)} .url file(s) in '{root}'.")
        if not shortcut_files:
            return summary

        def _handle_one(path_obj: pathlib.Path):
            raw_url, fallback_title = _extract_url_from_shortcut(path_obj)
            rel_parent = path_obj.parent.relative_to(root)
            if not raw_url:
                return path_obj, rel_parent, None
            rec = _fetch_url_record(raw_url, fallback_title=fallback_title, source_label="url_file")
            return path_obj, rel_parent, rec

        with ThreadPoolExecutor(max_workers=max(1, FETCH_WORKERS)) as pool:
            futures = [pool.submit(_handle_one, fpath) for fpath in shortcut_files]
            for fut in as_completed(futures):
                summary["total_processed"] += 1
                try:
                    src_path, rel_parent, rec = fut.result()
                    if rec is None:
                        summary["unknown_files"] += 1
                        summary["total_failed"] += 1
                        _safe_move_file(src_path, UNKNOWN_DIR, rel_parent)
                        continue

                    _upsert_url_result(conn, rec)
                    st = rec.get("status", "error")
                    if st == "active":
                        summary["active_urls"] += 1
                        summary["total_success"] += 1
                        _safe_move_file(src_path, SORTED_DIR / "active", rel_parent)
                    elif st == "protected":
                        summary["protected_urls"] += 1
                        summary["total_success"] += 1
                        _safe_move_file(src_path, SORTED_DIR / "protected", rel_parent)
                    elif st == "caveat":
                        summary["caveat_urls"] += 1
                        summary["total_success"] += 1
                        _safe_move_file(src_path, SORTED_DIR / "caveat", rel_parent)
                    elif st == "dead":
                        summary["dead_urls"] += 1
                        summary["total_failed"] += 1
                        _safe_move_file(src_path, DEAD_LINK_DIR, rel_parent)
                    elif st == "skipped":
                        summary["total_skipped"] += 1
                        _safe_move_file(src_path, UNKNOWN_DIR, rel_parent)
                    else:
                        summary["errors"] += 1
                        summary["total_failed"] += 1
                        _safe_move_file(src_path, UNKNOWN_DIR, rel_parent)
                except Exception as exc:
                    summary["errors"] += 1
                    summary["total_failed"] += 1
                    LOGGER.error(f"Error processing shortcut file: {exc}")

        for sub in sorted(root.rglob("*"), key=lambda p: len(p.parts), reverse=True):
            if sub.is_dir():
                try:
                    sub.rmdir()
                except OSError:
                    pass

        return summary
    finally:
        if owns_conn and conn is not None:
            conn.close()


def _epoch_to_iso(ts_val) -> str:
    if isinstance(ts_val, (int, float)) and ts_val > 0:
        return datetime.datetime.fromtimestamp(ts_val, tz=datetime.timezone.utc).isoformat(
            timespec="seconds"
        )
    return _utc_now_iso()


def process_pushbullet(conn: sqlite3.Connection | None = None) -> dict:
    """Fetch active pushes from Pushbullet API, fetch page metadata, store in DB, and delete synced pushes."""
    if BASE_DIR is None:
        initialize()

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

    try:
        if not PUSHBULLET_API_KEY:
            LOGGER.info("PUSHBULLET_API_KEY not configured; skipping live Pushbullet sync.")
            return summary

        headers = {"Access-Token": PUSHBULLET_API_KEY}
        cursor: str | None = None

        while True:
            summary["batches"] += 1
            params = {"active": "true", "limit": 50}
            if cursor:
                params["cursor"] = cursor

            try:
                resp = requests.get(
                    PUSHBULLET_API_BASE,
                    headers=headers,
                    params=params,
                    timeout=REQUEST_TIMEOUT,
                )
                resp.raise_for_status()
                payload = resp.json()
            except Exception as exc:
                summary["errors"] += 1
                LOGGER.error(f"Pushbullet fetch failed on batch {summary['batches']}: {exc}")
                break

            pushes = payload.get("pushes") or []
            if not pushes:
                LOGGER.info(f"Pushbullet batch {summary['batches']}: 0 pushes returned; done.")
                break

            summary["total_seen"] += len(pushes)
            for push in pushes:
                iden = push.get("iden")
                push_type = push.get("type", "")
                title = (push.get("title") or "").strip()
                body = (push.get("body") or "").strip()
                url_val = (push.get("url") or "").strip()
                created_iso = _epoch_to_iso(push.get("created"))
                modified_iso = _epoch_to_iso(push.get("modified") or push.get("created"))

                candidate = url_val
                if not candidate and body:
                    m = re.search(r'https?://[^\s<>"]+', body)
                    if m:
                        candidate = m.group(0).strip()

                if not candidate and push_type == "note" and body:
                    candidate = body

                if not candidate:
                    summary["skipped"] += 1
                    continue

                fetched = _fetch_url_record(
                    candidate,
                    fallback_title=title or body[:120],
                    source_label="pushbullet",
                    created_at=created_iso,
                    updated_at=modified_iso,
                )
                if not fetched.get("snippet") and body:
                    fetched["snippet"] = body[:1200]
                fetched["source"] = "pushbullet"
                fetched["created_at"] = created_iso
                fetched["updated_at"] = modified_iso

                try:
                    _upsert_url_result(conn, fetched)
                    summary["links_stored"] += 1
                except Exception as exc:
                    summary["errors"] += 1
                    LOGGER.error(f"Failed storing Pushbullet push '{iden}': {exc}")
                    continue

                if iden:
                    try:
                        del_resp = requests.delete(
                            f"{PUSHBULLET_API_BASE}/{iden}",
                            headers=headers,
                            timeout=REQUEST_TIMEOUT,
                        )
                        if del_resp.status_code in (200, 204):
                            summary["removed"] += 1
                        else:
                            summary["errors"] += 1
                            LOGGER.warning(
                                f"Pushbullet DELETE returned {del_resp.status_code} for iden={iden}"
                            )
                    except Exception as exc:
                        summary["errors"] += 1
                        LOGGER.warning(f"Pushbullet DELETE failed for iden={iden}: {exc}")

            cursor = payload.get("cursor")
            if not cursor:
                break

        LOGGER.info(
            f"Pushbullet complete across {summary['batches']} batch(es): "
            f"{summary['links_stored']} link(s) stored, {summary['removed']} removed, "
            f"{summary['skipped']} skipped, {summary['errors']} error(s) "
            f"(out of {summary['total_seen']} push(es))."
        )
        return summary
    finally:
        if owns_conn and conn is not None:
            conn.close()


def fetch_missing_db_urls(
    conn: sqlite3.Connection | None = None,
    limit: int | None = None,
    all_rows: bool | None = None,
    since_utc: str | None = None,
) -> dict:
    """
    Fallback pass over SQLite `links` rows that lack usable metadata or are `pending`,
    actively fetching eligible HTTP(S) candidates and updating the DB.
    """
    if BASE_DIR is None:
        initialize()

    sweep_all = CLASSIFY_ALL_DB if all_rows is None else bool(all_rows)
    owns_conn = False
    if conn is None:
        conn = db_initialize()
        owns_conn = True

    stats = {
        "candidates": 0,
        "fetched": 0,
        "skipped_non_http": 0,
        "invalid_skipped": 0,
        "errors": 0,
    }

    try:
        sql = """
            SELECT id, url, title, snippet, description, source, tags, created_at
            FROM links
            WHERE url IS NOT NULL AND TRIM(url) != ""
              AND (category IS NULL OR TRIM(category) = "" OR LOWER(category) = "unknown")
              AND (
                  LOWER(COALESCE(status, "")) = "pending"
                  OR snippet IS NULL OR TRIM(snippet) = ""
                  OR title IS NULL OR TRIM(title) = ""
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
            return stats

        def _worker(row):
            row_id = row["id"]
            raw_url = row["url"]
            old_title = row["title"] or ""
            old_snippet = row["snippet"] or ""
            old_desc = row["description"] or ""
            src_label = row["source"] or "db_fallback"
            created_at = row["created_at"] or _utc_now_iso()

            bucket, _ = prepare_candidate_url(raw_url)
            if bucket in {"non_http", "local_file"}:
                return row_id, raw_url, bucket, None
            if bucket == "invalid":
                return row_id, raw_url, "invalid", None

            rec = _fetch_url_record(
                raw_url,
                fallback_title=old_title,
                source_label=f"db_fallback:{src_label}",
                created_at=created_at,
            )
            if old_snippet and not rec.get("snippet"):
                rec["snippet"] = old_snippet
            if old_desc and not rec.get("description"):
                rec["description"] = old_desc
            return row_id, raw_url, "http", rec

        with ThreadPoolExecutor(max_workers=max(1, int(FETCH_WORKERS))) as pool:
            futures = [pool.submit(_worker, r) for r in rows]
            for fut in as_completed(futures):
                try:
                    row_id, raw_url, mode, rec = fut.result()
                    if mode in {"non_http", "local_file"}:
                        stats["skipped_non_http"] += 1
                        with DB_LOCK:
                            conn.execute(
                                "UPDATE links SET status = ?, updated_at = ? WHERE id = ?",
                                ("skipped", _utc_now_iso(), row_id),
                            )
                            conn.commit()
                    elif mode == "invalid":
                        stats["invalid_skipped"] += 1
                        with DB_LOCK:
                            conn.execute(
                                "UPDATE links SET status = ?, updated_at = ? WHERE id = ?",
                                ("invalid", _utc_now_iso(), row_id),
                            )
                            conn.commit()
                    elif rec is not None:
                        _upsert_url_result(conn, rec)
                        stats["fetched"] += 1
                except Exception as exc:
                    stats["errors"] += 1
                    LOGGER.warning(f"Fallback fetch worker error: {exc}")

        return stats
    finally:
        if owns_conn and conn is not None:
            conn.close()


def _compute_age_bucket(description: str, created_at: str) -> str:
    match = _META_DATE_RE.search(description or "")
    candidate_str = (match.group(1).strip() if match else "") or (created_at or "").strip()
    dt: datetime.datetime | None = None

    if candidate_str:
        iso_cand = candidate_str.replace("Z", "+00:00")
        try:
            dt = datetime.datetime.fromisoformat(iso_cand)
        except ValueError:
            for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%b %d, %Y", "%B %d, %Y", "%d %b %Y"):
                try:
                    dt = datetime.datetime.strptime(candidate_str[:25], fmt).replace(
                        tzinfo=datetime.timezone.utc
                    )
                    break
                except ValueError:
                    continue

    if dt is None:
        return "current"

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)

    now = datetime.datetime.now(datetime.timezone.utc)
    age_days = max(0, (now - dt).days)
    if age_days <= 30:
        return "recent"
    if age_days <= 365:
        return "current"
    return "dated"


def _ollama_preflight() -> tuple[bool, str]:
    tags_url = f"{_normalize_ollama_host(OLLAMA_HOST)}/api/tags"
    try:
        resp = requests.get(tags_url, timeout=5)
        resp.raise_for_status()
        return True, ""
    except Exception as exc:
        return False, f"Ollama preflight check failed at '{OLLAMA_HOST}' ({exc})"


def _classify_one_with_ollama(
    client: ollama.Client,
    url: str,
    title: str,
    snippet: str,
    description: str,
    tags: str,
    age_bucket: str,
) -> str:
    parsed = urlparse(url if _SCHEME_RE.match(url or "") else f"https://{url or ''}")
    host_path = f"{parsed.netloc}{parsed.path}"[:180]
    text_body = (snippet or description or title or host_path)[:900]

    examples_block = "\n".join(
        f"- Title: {ex['title']} | URL: {ex['url']} | Snippet: {ex['snippet']} -> {ex['category']}"
        for ex in FEW_SHOT_EXAMPLES
    )
    allowed_list = ", ".join(CATEGORIES)

    prompt = (
        f"Classify the web item into ONE exact category from this list:\n"
        f"[{allowed_list}]\n\n"
        f"Examples:\n{examples_block}\n\n"
        f"Item:\n"
        f"URL/Label: {host_path or url}\n"
        f"Title: {title or 'N/A'}\n"
        f"Tags: {tags or 'N/A'}\n"
        f"Content: {text_body or 'N/A'}\n\n"
        f"Respond with ONLY the exact category name."
    )

    resp = client.generate(
        model=OLLAMA_MODEL,
        prompt=prompt,
        options={"temperature": 0.0},
    )
    raw_cat = (resp.get("response") or "").strip().strip("'\"`.").lower()

    if raw_cat in CATEGORIES:
        return f"[{age_bucket}] {raw_cat}"

    for cat in CATEGORIES:
        if cat != "unknown" and cat in raw_cat:
            return f"[{age_bucket}] {cat}"

    return f"[{age_bucket}] unknown"


def classify_db_links(
    conn: sqlite3.Connection | None = None,
    limit: int | None = None,
    statuses: tuple[str, ...] = ("pending", "active", "protected", "caveat"),
    all_unclassified: bool | None = None,
    since_utc: str | None = None,
) -> dict:
    """Classify unclassified SQLite `links` rows via Ollama with preflight and circuit breaker."""
    if BASE_DIR is None:
        initialize()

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
        placeholders = ",".join("?" for _ in statuses)
        sql = f"""
            SELECT id, url, title, snippet, description, source, tags, created_at
            FROM links
            WHERE (category IS NULL OR TRIM(category) = "" OR LOWER(category) = "unknown")
              AND LOWER(COALESCE(status, "")) IN ({placeholders})
        """
        params: list = [s.lower() for s in statuses]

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
        if not rows:
            LOGGER.info("No unclassified links found matching current filter.")
            return summary

        ok, err_msg = _ollama_preflight()
        if not ok:
            LOGGER.warning(f"{err_msg}; skipping DB classification pass.")
            return summary

        LOGGER.info(
            f"Starting Ollama DB classification pass "
            f"({'entire DB' if sweep_all else 'current run'}) for {len(rows)} link(s) using '{OLLAMA_MODEL}'."
        )

        client = ollama.Client(host=_normalize_ollama_host(OLLAMA_HOST), timeout=OLLAMA_TIMEOUT)
        consecutive_failures = 0
        max_consecutive_failures = 10

        with ThreadPoolExecutor(max_workers=max(1, int(CLASSIFY_WORKERS))) as pool:
            futures = {}
            for row in rows:
                row_tuple = (
                    row["id"],
                    row["url"] or "",
                    row["title"] or "",
                    row["snippet"] or "",
                    row["description"] or "",
                    row["source"] or "",
                    row["tags"] or "",
                    row["created_at"] or "",
                )
                _, r_url, r_title, r_snip, r_desc, _, r_tags, r_created = row_tuple
                bucket = _compute_age_bucket(r_desc, r_created)
                fut = pool.submit(
                    _classify_one_with_ollama,
                    client,
                    r_url,
                    r_title,
                    r_snip,
                    r_desc,
                    r_tags,
                    bucket,
                )
                futures[fut] = row_tuple

            for fut in as_completed(futures):
                row_id, url, *_ = futures[fut]
                try:
                    assigned = fut.result()
                    with DB_LOCK:
                        conn.execute(
                            "UPDATE links SET category = ?, updated_at = ? WHERE id = ?",
                            (assigned, _utc_now_iso(), row_id),
                        )
                        conn.commit()
                    if assigned.endswith("] unknown"):
                        summary["still_unknown"] += 1
                        consecutive_failures += 1
                    else:
                        summary["classified"] += 1
                        consecutive_failures = 0
                except Exception as exc:
                    summary["errors"] += 1
                    consecutive_failures += 1
                    LOGGER.warning(f"Ollama classification failed for id={row_id} ('{url}'): {exc}")

                if consecutive_failures >= max_consecutive_failures:
                    LOGGER.warning(
                        f"Circuit breaker triggered after {consecutive_failures} consecutive unknown/error results; stopping pass."
                    )
                    for pending_fut in futures:
                        if not pending_fut.done():
                            pending_fut.cancel()
                    break

        LOGGER.info(f"Ollama DB classification summary: {summary}")
        return summary
    finally:
        if owns_conn and conn is not None:
            conn.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="URL Organizer 2 pipeline")
    parser.add_argument(
        "--all-db",
        action="store_true",
        help="Include all eligible rows in SQLite rather than only rows updated in the current run",
    )
    parser.add_argument(
        "--classify-only",
        action="store_true",
        help="Skip Pushbullet sync, .url file scan, and DB fallback fetch; run Ollama classification only",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional row limit for DB fallback fetch and Ollama classification",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    initialize()
    conn = db_initialize()

    try:
        if not args.classify_only:
            pb_summary = process_pushbullet(conn=conn)
            LOGGER.info(f"Pushbullet processing summary: {pb_summary}")

            file_summary = process_files(conn=conn)
            LOGGER.info(f"File processing summary: {file_summary}")

            fb_summary = fetch_missing_db_urls(
                conn=conn,
                limit=args.limit,
                all_rows=True if args.all_db else None,
            )
            LOGGER.info(f"DB fallback fetch summary: {fb_summary}")

        cls_summary = classify_db_links(
            conn=conn,
            limit=args.limit,
            all_unclassified=True if args.all_db else None,
        )
        LOGGER.info(f"Final DB classification summary: {cls_summary}")
    finally:
        try:
            conn.close()
            LOGGER.info("Database connection closed.")
        except Exception:
            pass


if __name__ == "__main__":
    main()