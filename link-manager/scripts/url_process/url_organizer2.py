import os, sys, configparser, logging, pathlib, shutil
import threading, concurrent
import concurrent.futures
import sqlite3
import time, datetime, re
import csv,json, html, zipfile
import requests,urllib3
import bs4
import ollama

BASE_DIR: pathlib.Path | None = None
LOGS_DIR: pathlib.Path | None = None
DB_PATH: pathlib.Path | None = None
ENV_FILE: pathlib.Path | None = None

RUN_TIMESTAMP = None
LOGGER = logging.getLogger("URLOrganizer2")
HTTP_SESSION = None
DB_LOCK = None
PUSHBULLET_API_KEY = ""

FETCH_WORKERS = 16
REQUEST_TIMEOUT = 10
DEAD_STATUS_CODES = None
PROTECTED_STATUS_CODES = None
SUSPECT_BODY_BYTES = 512
DEFAULT_HEADERS = None


def _load_env_file(env_path_str):
    """
    Load environment variables from a .env file.

    Args:
        env_path_str (str): The path to the .env file.
    """
    if not os.path.exists(env_path_str):
        return
    try:
        with open(env_path_str, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                
                if not line or line.startswith("#") or "=" not in line:
                    continue
                    
                key, _, val = line.partition("=")
                key = key.strip()
                val = val.strip().strip('"').strip("'")
        
                if key and key not in os.environ:
                    os.environ[key] = val
    except OSError as e:
        LOGGER.warning(f"Could not read .env file '{env_path_str}': {e}")

    return


def initialize():
    """
    Initialize the URL organizer script.

    This function can be used to set up any necessary configurations or resources
    before processing files or URLs.
    """


    #root = ['config', 'logs', 'input', 'output']
    # subfolders
    #config = ['.env']
    #logs = ['archives', './']
    #archives= ['errors', 'audit_pass', 'audit_fail', 'audit_dead' ]
    #input = ['zip', 'txt', 'url', 'html', 'js', 'json', 'xml', 'csv']
    #output = ['sorted', 'dead', 'unknown' ]
    # check dir structure, create all folders not present
    global RUN_TIMESTAMP
    RUN_TIMESTAMP = datetime.datetime.now().strftime("%Y%m%d%H%M%S")

    global LOGGER, HTTP_SESSION, DB_LOCK, PUSHBULLET_API_KEY
    global BASE_DIR, LOGS_DIR, DB_PATH, ENV_FILE
    global FETCH_WORKERS, REQUEST_TIMEOUT
    global DEAD_STATUS_CODES, PROTECTED_STATUS_CODES, SUSPECT_BODY_BYTES, DEFAULT_HEADERS

    # script_root = os.path.dirname(os.path.abspath(__file__))
    # BASE_DIR = pathlib.Path(script_root)
    # LOGS_DIR = BASE_DIR / "logs"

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
        *[input_dir / ext for ext in ( "_dump", "_txt", "_url", "html", "js", "json", "xml", "csv", "zip",  )],
        output_dir,
        *[output_dir / sub for sub in ("sorted", "dead", "unknown")],
        archives_dir,
        *[archives_dir / sub for sub in ("_dump", "errors", "audit_pass", "audit_fail", "audit_dead")],        
    ]

    for folder in folders_to_create:
        folder.mkdir(parents=True, exist_ok=True)


    FETCH_WORKERS = 16
    REQUEST_TIMEOUT = 10
    DEAD_STATUS_CODES = {404, 410, 500, 502, 503, 504}
    PROTECTED_STATUS_CODES = {401, 403, 405, 429}
    SUSPECT_BODY_BYTES = 512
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
        

        fh = logging.FileHandler(str(LOGS_DIR /  f"log_{RUN_TIMESTAMP}.log"), encoding="utf-8")
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d - %(message)s"))

        ch = logging.StreamHandler()
        ch.setLevel(logging.INFO)
        ch.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))

        LOGGER.addHandler(fh)
        LOGGER.addHandler(ch)

    _load_env_file(str(ENV_FILE))
    PUSHBULLET_API_KEY = os.environ.get("PUSHBULLET_API_KEY", "").strip()


    session = requests.Session()
    
    retries = urllib3.util.retry.Retry(
        total=2,
        backoff_factor=0.5,
        status_forcelist=[500, 502, 503, 504],
        raise_on_status=False,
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

    This function can be used to set up the database connection or create necessary tables.
    """

    target = target_db_path or DB_PATH
    conn = sqlite3.connect(str(target), timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")

    return conn


def _upsert_url_result(conn, record):
    """
    Insert or update a link record in the Laravel `links` table.
    Adjust the column list below to match your `create_links_table` migration.
    """
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "url": record["url"],
        "title": record.get("title"),
        "category": record.get("category") or "unknown",
        "status": record.get("status") or "pending",
        "http_status": record.get("http_status"),
        "snippet": record.get("snippet"),
        "source": record.get("source"),
        "tags": record.get("tags"),
        "description": record.get("description"),
        "created_at": now,
        "updated_at": now,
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
    """
    Process a single file.

    Args:
        file_path (str): The path to the file to be processed.
    Returns:
        str: The result of the file processing.
    """

    
    # type to process [zip, txt, url, html, js, json, xml, csv]

    return


def _txt(file_path):
    """
    Process a text file.

    Args:
        file_path (str): The path to the text file to be processed.
    Returns:
        str: The result of the text file processing.
    """
    return

def _zip(file_path):
    """
    Process a zip file.

    Args:
        file_path (str): The path to the zip file to be processed.
    Returns:
        str: The result of the zip file processing.
    """
    return

def _json(file_path):
    """
    Process a JSON file.

    Args:
        file_path (str): The path to the JSON file to be processed.
    Returns:
        str: The result of the JSON file processing.
    """
    return

def _extract_url_from_shortcut(file_path: pathlib.Path) -> str | None:
    """Extract a URL from a `.url` shortcut file or fall back to regex."""
    raw_text = ""
    try:
        raw_text = file_path.read_text(encoding="utf-8", errors="ignore")
    except OSError as e:
        LOGGER.warning(f"Failed reading URL file '{file_path}': {e}")
        return None

    parser = configparser.ConfigParser(interpolation=None)
    try:
        parser.read_string(raw_text)
        for section in parser.sections():
            for key, val in parser.items(section):
                if key.lower() == "url" and val.strip():
                    return val.strip()
    except configparser.Error as e:
        LOGGER.debug(f"ConfigParser fallback for '{file_path.name}': {e}")

    match = re.search(r"https?://[^\s<>\"']+", raw_text)
    return match.group(0).strip() if match else None

def _url(file_path):
    """
    Process a single `.url` file: extract its URL, check liveness/metadata,
    and return a record dictionary ready for `_upsert_url_result`.
    """
    path = pathlib.Path(file_path)
    source_label = f"_url/{path.name}"
    fallback_title = path.stem.strip() or None

    url = _extract_url_from_shortcut(path)
    if not url:
        return {
            "url": None,
            "title": fallback_title,
            "category": "unknown",
            "status": "error",
            "http_status": None,
            "snippet": None,
            "source": source_label,
            "error": f"No valid URL found in '{path.name}'",
        }

    session = HTTP_SESSION or requests.Session()
    headers = DEFAULT_HEADERS or {}
    timeout = REQUEST_TIMEOUT or 10
    dead_codes = DEAD_STATUS_CODES or {404, 410, 500, 502, 503, 504}
    protected_codes = PROTECTED_STATUS_CODES or {401, 403, 405, 429}
    suspect_limit = SUSPECT_BODY_BYTES or 512

    try:
        resp = session.get(
            url,
            headers=headers,
            timeout=timeout,
            stream=True,
            allow_redirects=True,
        )
        status_code = resp.status_code

        if status_code in dead_codes:
            try:
                preview = next(resp.iter_content(chunk_size=suspect_limit + 1), b"")
            except Exception:
                preview = b""
            LOGGER.debug(
                f"Dead URL ({status_code}, suspect_short_body={len(preview) < suspect_limit}): {url}"
            )
            return {
                "url": url,
                "title": fallback_title,
                "category": "unknown",
                "status": "dead",
                "http_status": status_code,
                "snippet": None,
                "source": source_label,
            }

        if status_code in protected_codes or status_code >= 400:
            return {
                "url": url,
                "title": fallback_title,
                "category": "unknown",
                "status": "protected",
                "http_status": status_code,
                "snippet": None,
                "source": source_label,
            }

        chunks = bytearray()
        for chunk in resp.iter_content(chunk_size=8192):
            if chunk:
                chunks.extend(chunk)
                if len(chunks) >= 250_000:
                    break

        soup = bs4.BeautifulSoup(bytes(chunks), "html.parser")
        title_str = soup.title.get_text(" ", strip=True) if soup.title else ""
        title = " ".join(title_str.split())[:255] or fallback_title

        for tag in soup(["script", "style", "nav", "header", "footer"]):
            tag.decompose()

        plain_text = " ".join(soup.get_text(separator=" ", strip=True).split())
        snippet = plain_text[:500] if plain_text else None

        return {
            "url": url,
            "title": title,
            "category": "unknown",
            "status": "active",
            "http_status": status_code,
            "snippet": snippet,
            "source": source_label,
        }

    except (
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
        urllib3.exceptions.MaxRetryError,
        urllib3.exceptions.TimeoutError,
    ) as e:
        LOGGER.warning(f"Timeout/connection issue for '{url}' ({path.name}): {e}")
        return {
            "url": url,
            "title": fallback_title,
            "category": "unknown",
            "status": "protected",
            "http_status": None,
            "snippet": None,
            "source": source_label,
            "error": str(e),
        }

    except requests.RequestException as e:
        LOGGER.warning(f"Request error for '{url}' ({path.name}): {e}")
        return {
            "url": url,
            "title": fallback_title,
            "category": "unknown",
            "status": "dead",
            "http_status": None,
            "snippet": None,
            "source": source_label,
            "error": str(e),
        }

    return


def _safe_move_file(src: pathlib.Path, dest_dir: pathlib.Path) -> pathlib.Path:
    """Move `src` into `dest_dir` (flat), appending a timestamp on name collisions."""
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


def process_urls(files_path, conn=None, archive_dir=None, error_dir=None):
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
    err_dest = pathlib.Path(error_dir) if error_dir else (BASE_DIR / "archives" / "errors")

    stats = {
        "files_found": 0,
        "processed": 0,
        "active": 0,
        "protected": 0,
        "dead": 0,
        "errors": 0,
    }

    try:
        if not target_dir.exists() or not target_dir.is_dir():
            LOGGER.warning(f"Target directory '{target_dir}' does not exist or is not a directory.")
            return stats

        url_files = [
            p for p in target_dir.rglob("*.url")
            if p.is_file() and p.suffix.lower() == ".url"
        ]
        stats["files_found"] = len(url_files)
        LOGGER.info(f"Found {len(url_files)} .url file(s) in '{target_dir}'.")

        if not url_files:
            _cleanup_empty_dirs(target_dir)
            return stats

        with concurrent.futures.ThreadPoolExecutor(max_workers=FETCH_WORKERS) as executor:
            futures = {executor.submit(_url, file_path): file_path for file_path in url_files}
            for future in concurrent.futures.as_completed(futures):
                file_path = futures[future]
                stats["processed"] += 1

                try:
                    result = future.result() or {}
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
                    elif status == "protected":
                        stats["protected"] += 1
                    elif status == "dead":
                        stats["dead"] += 1
                    else:
                        stats["errors"] += 1

                    _safe_move_file(file_path, pass_dest)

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

    Returns:
        dict: Summary counts for the run.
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
    error_archive_dir = BASE_DIR / "archives" / "errors"

    try:
        url_stats = process_urls(
            url_dir,
            conn=conn,
            archive_dir=audit_pass_dir,
            error_dir=error_archive_dir,
        )

        summary["active_urls"] += url_stats["active"]
        summary["protected_urls"] += url_stats["protected"]
        summary["dead_urls"] += url_stats["dead"]
        summary["errors"] += url_stats["errors"]
        summary["total_processed"] += url_stats["processed"]
        summary["total_success"] += max(0, url_stats["processed"] - url_stats["errors"])
        summary["total_failed"] += url_stats["errors"]

        # Move any non-.url files left in input/ or its subfolders to output/unknown
        # (excluding _url so we don't touch anything else unexpectedly)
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
    for attempt in range(max_retries):
        resp = HTTP_SESSION.request(method, url, **kwargs)
        if resp.status_code != 429:
            return resp
        retry_after = resp.headers.get("Retry-After")
        try:
            sleep_for = max(1.0, float(retry_after))
        except (TypeError, ValueError):
            sleep_for = min(30.0, 1.5 * (2 ** attempt))
        LOGGER.warning(
            f"Pushbullet rate limit (429) on {method} {url}; sleeping {sleep_for:.1f}s "
            f"(attempt {attempt + 1}/{max_retries})."
        )
        time.sleep(sleep_for)
    return resp

def _fetch_pushbullet_pushes(cursor=None, batch_size=500, active=None):
    """
    Fetches one page of pushes from Pushbullet (up to 500 per request).

    Args:
        cursor (str | None): Pagination cursor from a previous page.
        batch_size (int): Max pushes per page (capped at 500 by Pushbullet).
        active (str | None): None to fetch both active and inactive pushes,
                             or 'true' / 'false' to filter explicitly.
    """
    if not PUSHBULLET_API_KEY:
        LOGGER.warning("PUSHBULLET_API_KEY is not set; skipping Pushbullet fetch.")
        return [], None

    pushbullet_api_base = "https://api.pushbullet.com/v2/pushes"
    headers = {"Access-Token": PUSHBULLET_API_KEY}
    safe_limit = max(1, min(int(batch_size), 500))
    params = {"limit": safe_limit}
    if active in ("true", "false"):
        params["active"] = active
    if cursor:
        params["cursor"] = cursor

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


# def process_pushbullet(conn=None, batch_size=500, active=None, delete_delay=0.05):
#     """
#     Loops through Pushbullet pushes in batches until done:
#       1. Fetches a batch of pushes.
#       2. Stores link pushes in SQLite with the push's timestamp.
#       3. Deletes each stored push from Pushbullet with 429 retry/backoff.
#     """
#     pushbullet_api_base = "https://api.pushbullet.com/v2/pushes"

#     owns_conn = False
#     if conn is None:
#         conn = db_initialize()
#         owns_conn = True

#     summary = {
#         "batches": 0,
#         "total_seen": 0,
#         "links_stored": 0,
#         "removed": 0,
#         "skipped": 0,
#         "errors": 0,
#     }
#     cursor = None

#     try:
#         while True:
#             pushes, next_cursor = _fetch_pushbullet_pushes(
#                 cursor=cursor,
#                 batch_size=batch_size,
#                 active=active,
#             )
#             summary["batches"] += 1
#             summary["total_seen"] += len(pushes)

#             if not pushes:
#                 LOGGER.info(f"Pushbullet batch {summary['batches']}: 0 pushes returned; done.")
#                 break

#             LOGGER.info(f"Pushbullet batch {summary['batches']}: fetched {len(pushes)} push(es).")

#             for push in pushes:
#                 url = (push.get("url") or "").strip()
#                 if not url:
#                     summary["skipped"] += 1
#                     continue

#                 title = (push.get("title") or push.get("body") or "").strip() or None
#                 iden = push.get("iden")
#                 created_ts = _push_timestamp_to_utc_str(push, ("created", "modified"))
#                 modified_ts = _push_timestamp_to_utc_str(push, ("modified", "created"))

#                 record = {
#                     "url": url,
#                     "title": title,
#                     "category": "unknown",
#                     "status": "pending",
#                     "http_status": None,
#                     "snippet": (push.get("body") or "").strip() or None,
#                     "source": "pushbullet",
#                     "tags": None,
#                     "description": None,
#                     "created_at": created_ts,
#                     "updated_at": modified_ts,
#                 }

#                 try:
#                     _upsert_url_result(conn, record)
#                     summary["links_stored"] += 1
#                 except sqlite3.Error as e:
#                     LOGGER.error(f"DB error storing Pushbullet link '{url}': {e}")
#                     summary["errors"] += 1
#                     continue

#                 if iden:
#                     try:
#                         del_resp = _request_with_rate_limit_retry(
#                             "DELETE",
#                             f"{pushbullet_api_base}/{iden}",
#                             headers={"Access-Token": PUSHBULLET_API_KEY},
#                             timeout=REQUEST_TIMEOUT,
#                         )
#                         del_resp.raise_for_status()
#                         summary["removed"] += 1
#                         if delete_delay > 0:
#                             time.sleep(delete_delay)
#                     except requests.RequestException as e:
#                         LOGGER.error(f"Failed to remove Pushbullet push '{iden}': {e}")
#                         summary["errors"] += 1
#                 else:
#                     LOGGER.warning(f"Pushbullet link '{url}' missing 'iden'; stored in DB but could not remove.")
#                     summary["errors"] += 1

#             LOGGER.info(
#                 f"Pushbullet batch {summary['batches']} finished | "
#                 f"Stored: {summary['links_stored']} | Removed: {summary['removed']} | Skipped: {summary['skipped']}"
#             )

#             if not next_cursor:
#                 break
#             cursor = next_cursor

#         LOGGER.info(
#             f"Pushbullet complete across {summary['batches']} batch(es): "
#             f"{summary['links_stored']} link(s) stored, {summary['removed']} removed, "
#             f"{summary['skipped']} skipped, {summary['errors']} error(s) "
#             f"(out of {summary['total_seen']} push(es))."
#         )
#         return summary

#     except requests.RequestException as e:
#         LOGGER.error(f"Pushbullet API error during batch {summary['batches']}: {e}")
#         summary["errors"] += 1
#         return summary
#     finally:
#         if owns_conn and conn is not None:
#             conn.close()

#     return

def process_pushbullet(
    conn=None,
    batch_size=500,
    active="true",
    delete_delay=0.05,
    batch_delay=0.5,
    max_batches=None,
    max_empty_link_batches=3,
):
    pushbullet_api_base = "https://api.pushbullet.com/v2/pushes"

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
                url = (push.get("url") or "").strip()
                if not url:
                    summary["skipped"] += 1
                    batch_skipped += 1
                    continue

                title = (push.get("title") or push.get("body") or "").strip() or None
                iden = push.get("iden")
                created_ts = _push_timestamp_to_utc_str(push, ("created", "modified"))
                modified_ts = _push_timestamp_to_utc_str(push, ("modified", "created"))

                record = {
                    "url": url,
                    "title": title,
                    "category": "unknown",
                    "status": "pending",
                    "http_status": None,
                    "snippet": (push.get("body") or "").strip() or None,
                    "source": "pushbullet",
                    "tags": None,
                    "description": None,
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
                            headers={"Access-Token": PUSHBULLET_API_KEY},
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






def main():
    """
    Main function to execute the URL organizer script.
    """

    initialize()
    conn = db_initialize()

    try:
        #process push bullet
        summary1 = process_pushbullet(conn=conn, batch_size=200, active="true")
        LOGGER.info(f"Pushbullet processing summary: {summary1}")
        
        #process files
        summary2 = process_files(file_paths=[], conn=conn)
        LOGGER.info(f"File processing summary: {summary2}")


    finally:
        if conn is not None:
            conn.close()
            LOGGER.info("Database connection closed.")


    return

if __name__ == "__main__":
    main()
