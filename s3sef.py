#!/usr/bin/env python3
"""
S3SEF - S3 Storage Endpoint Finder
Hunts for cloud storage buckets (S3, GCS, Azure Blob, Cloudflare R2)
by crawling JS files and endpoints on authorized domains.

Usage:
    python3 s3sef.py -l domains.txt -c 4 -o output.txt -t 20
"""

import argparse
import os
import re
import sys
import time
import signal
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from queue import Queue, Empty
from urllib.parse import urljoin, urlparse, urlunparse

try:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    from bs4 import BeautifulSoup
    import urllib3
except ImportError as e:
    print(f"[!] Missing dependency: {e.name}")
    print("[*] Install with: pip install requests beautifulsoup4")
    sys.exit(1)


# ----------------------------------------------------------------------------
# Silence ALL urllib3 noise (warnings + retry spam) — must be done before
# any Session is created.
# ----------------------------------------------------------------------------
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
try:
    urllib3.disable_warnings(urllib3.exceptions.RetryWarning)
except Exception:
    pass

# urllib3 loggers emit "Retrying (...)" at WARNING — push them above CRITICAL
for _name in (
    "urllib3",
    "urllib3.util",
    "urllib3.util.retry",
    "urllib3.connection",
    "urllib3.connectionpool",
    "urllib3.poolmanager",
    "urllib3.response",
    "requests",
    "requests.adapters",
    "requests.packages.urllib3",
):
    _lg = logging.getLogger(_name)
    _lg.setLevel(logging.CRITICAL + 10)
    _lg.propagate = False
    _lg.disabled = True

# Also monkey-patch Retry's logging — some urllib3 builds log inside .increment()
try:
    from urllib3.util.retry import Retry as _Retry
    if not getattr(_Retry, "_s3sef_patched", False):
        _orig_increment = _Retry.increment

        def _silent_increment(self, *a, **kw):
            try:
                return _orig_increment(self, *a, **kw)
            except Exception:
                # rebuild a dummy to fail gracefully
                raise

        _Retry.increment = _silent_increment
        _Retry._s3sef_patched = True
except Exception:
    pass


# ----------------------------------------------------------------------------
# Config
# ----------------------------------------------------------------------------
BUCKET_ENDPOINTS = (
    "s3.amazonaws.com",
    "storage.googleapis.com",
    "core.windows.net",
    "r2.cloudflarestorage.com",
)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
)

HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
}

DEFAULT_TIMEOUT = 12
CONNECT_TIMEOUT = 5
MAX_BODY_SIZE = 5 * 1024 * 1024
HTML_MAX_SIZE = 3 * 1024 * 1024

# Per-domain soft cap so a slow/hanging host can't stall the whole run
DOMAIN_BUDGET_SECONDS = 900   # 15 minutes per domain
JS_DRAIN_DEADLINE = 60        # seconds to wait for JS queue to drain

# Regex patterns
RE_URL = re.compile(
    r"""(?:"|'|`|=|\()((?:https?:)?//[^\s"'`<>\\)]+|/[a-zA-Z0-9._\-/]+?\.js(?:\?[^\s"'`<>\\)]*)?)""",
    re.IGNORECASE,
)
RE_JS_PATH = re.compile(
    r"""["'`(]([^"'`\s()<>]+\.js(?:\?[^"'`\s()<>]*)?)["'`)]""",
    re.IGNORECASE,
)
RE_BUCKET = re.compile(
    r"""([a-zA-Z0-9._\-]+\.(?:%s))""" % "|".join(re.escape(b) for b in BUCKET_ENDPOINTS),
    re.IGNORECASE,
)
RE_ABSOLUTE = re.compile(r"^https?://", re.IGNORECASE)
RE_PROTO_REL = re.compile(r"^//")

TEXT_CT_TOKENS = (
    "javascript", "ecmascript", "json", "html", "text", "xml", "css",
)

# ----------------------------------------------------------------------------
# Logging
# ----------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("s3sef")


# ----------------------------------------------------------------------------
# Real-time bucket writer
# ----------------------------------------------------------------------------
class BucketWriter:
    """Thread-safe, flush-on-write bucket persistence."""

    def __init__(self, path: str):
        self.path = path
        self.lock = threading.Lock()
        self.seen = set()
        try:
            # Create/truncate the output file at startup
            with open(self.path, "w", encoding="utf-8"):
                pass
        except Exception as e:
            log.error(f"cannot open output file {self.path}: {e}")

    def add_many(self, buckets: set, source: str):
        """Dedupe globally and write any new bucket immediately."""
        if not buckets:
            return
        new = []
        with self.lock:
            for b in buckets:
                if b not in self.seen:
                    self.seen.add(b)
                    new.append(b)
            if new:
                try:
                    with open(self.path, "a", encoding="utf-8") as f:
                        for b in new:
                            f.write(b + "\n")
                        f.flush()
                        os.fsync(f.fileno())
                except Exception as e:
                    log.error(f"write failed: {e}")

        for b in new:
            log.info(f"[+] BUCKET: {b}  (from {source})")

    def all(self):
        with self.lock:
            return sorted(self.seen)


# ----------------------------------------------------------------------------
# Shared state
# ----------------------------------------------------------------------------
class State:
    def __init__(self, workers: int, writer: BucketWriter):
        self.lock = threading.Lock()
        self.visited_pages = set()
        self.visited_js = set()
        self.stop = threading.Event()
        self.workers = workers
        self.writer = writer


# Scheme cache: netloc -> "http" | "https"
_scheme_cache = {}
_scheme_lock = threading.Lock()


def remember_scheme(netloc: str, scheme: str):
    with _scheme_lock:
        _scheme_cache[netloc.lower()] = scheme


def get_known_scheme(netloc: str):
    with _scheme_lock:
        return _scheme_cache.get(netloc.lower())


# ----------------------------------------------------------------------------
# HTTP session factory (thread-local)
# ----------------------------------------------------------------------------
_thread_local = threading.local()


def get_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is not None:
        return sess

    sess = requests.Session()

    # Key change: NO read retries, NO connect retries.
    # Retrying a host that just RemoteDisconnected us is a waste of time
    # and the source of the 12s+ stalls seen in the logs.
    retries = Retry(
        total=0,
        connect=0,
        read=0,
        redirect=0,
        status=0,
        backoff_factor=0.0,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        max_retries=retries,
        pool_connections=64,
        pool_maxsize=64,
    )
    sess.mount("http://", adapter)
    sess.mount("https://", adapter)
    sess.headers.update(HEADERS)
    _thread_local.session = sess
    return sess


def _flip_scheme(url: str):
    try:
        p = urlparse(url)
        if p.scheme == "https":
            return urlunparse(("http", p.netloc, p.path, p.params, p.query, p.fragment))
        if p.scheme == "http":
            return urlunparse(("https", p.netloc, p.path, p.params, p.query, p.fragment))
    except Exception:
        pass
    return None


def safe_get(url: str, timeout: int = DEFAULT_TIMEOUT, max_size: int = MAX_BODY_SIZE):
    """GET url with scheme fallback. Returns (url, text_or_None, final_url)."""
    r = None
    last_err = None
    used_url = url

    candidates = [url]
    flipped = _flip_scheme(url)
    if flipped:
        candidates.append(flipped)

    for attempt_url in candidates:
        try:
            r = get_session().get(
                attempt_url,
                timeout=(CONNECT_TIMEOUT, timeout),
                allow_redirects=True,
                stream=True,
                verify=False,
            )
            used_url = attempt_url
            break
        except Exception as e:
            last_err = e
            r = None
            continue

    if r is None:
        log.debug(f"Req fail {url}: {last_err}")
        return url, None, url

    try:
        if r.status_code >= 400:
            return used_url, None, r.url

        ctype = (r.headers.get("Content-Type") or "").lower()
        path_lower = urlparse(used_url).path.lower()
        looks_like_js = path_lower.endswith(".js")

        if ctype:
            if not any(t in ctype for t in TEXT_CT_TOKENS):
                if not looks_like_js:
                    return used_url, None, r.url
        else:
            if not looks_like_js:
                return used_url, None, r.url

        content_length = r.headers.get("Content-Length")
        if content_length and content_length.isdigit() and int(content_length) > max_size:
            return used_url, None, r.url

        chunks = []
        total = 0
        for chunk in r.iter_content(chunk_size=16384, decode_unicode=False):
            if not chunk:
                continue
            total += len(chunk)
            if total > max_size:
                break
            chunks.append(chunk)
        raw = b"".join(chunks)

        enc = r.encoding or r.apparent_encoding or "utf-8"
        try:
            text = raw.decode(enc, errors="replace")
        except Exception:
            text = raw.decode("utf-8", errors="replace")
        return used_url, text, r.url
    except Exception as e:
        log.debug(f"Read fail {url}: {e}")
        return used_url, None, url
    finally:
        try:
            r.close()
        except Exception:
            pass


# ----------------------------------------------------------------------------
# URL helpers
# ----------------------------------------------------------------------------
def normalize_base(base: str) -> str:
    if not RE_ABSOLUTE.match(base):
        base = "http://" + base
    p = urlparse(base)
    return urlunparse((p.scheme, p.netloc, "", "", "", ""))


def _strip_www(netloc: str) -> str:
    n = netloc.lower()
    if n.startswith("www."):
        n = n[4:]
    return n


def same_host(a: str, b: str) -> bool:
    try:
        return _strip_www(urlparse(a).netloc) == _strip_www(urlparse(b).netloc)
    except Exception:
        return False


def clean_url(u: str) -> str:
    u = u.strip().strip("'\"`")
    u = u.replace("\\/", "/").replace("\\u002F", "/").replace("\\u002f", "/")
    return u


def resolve(base_url: str, raw: str):
    raw = clean_url(raw)
    if not raw or raw.startswith(("data:", "javascript:", "mailto:", "tel:", "#",
                                  "blob:", "about:")):
        return None
    if RE_PROTO_REL.match(raw):
        scheme = urlparse(base_url).scheme or "http"
        raw = f"{scheme}:{raw}"
    try:
        return urljoin(base_url, raw)
    except Exception:
        return None


# ----------------------------------------------------------------------------
# Bucket extraction
# ----------------------------------------------------------------------------
def extract_buckets(text: str) -> set:
    found = set()
    if not text:
        return found
    for m in RE_BUCKET.finditer(text):
        host = m.group(1)
        host = host.split("/")[0].split("?")[0].strip(".,;:!?)\"'`")
        if not host or "." not in host or " " in host:
            continue
        found.add(host.lower())
    return found


# ----------------------------------------------------------------------------
# JS discovery
# ----------------------------------------------------------------------------
def find_js_refs(content: str, base_url: str):
    refs = set()
    if not content:
        return refs

    for m in RE_JS_PATH.finditer(content):
        u = resolve(base_url, m.group(1))
        if u:
            refs.add(u)

    for m in RE_URL.finditer(content):
        raw = m.group(1)
        if not raw:
            continue
        if ".js" not in raw.lower():
            continue
        u = resolve(base_url, raw)
        if u:
            refs.add(u)
    return refs


# ----------------------------------------------------------------------------
# HTML parsing
# ----------------------------------------------------------------------------
def parse_html(html: str, base_url: str):
    js_urls = set()
    page_urls = set()
    if not html:
        return js_urls, page_urls

    try:
        soup = BeautifulSoup(html, "html.parser")
    except Exception as e:
        log.debug(f"BS4 fail: {e}")
        return js_urls, page_urls

    for tag in soup.find_all("script"):
        src = tag.get("src")
        if src:
            u = resolve(base_url, src)
            if u:
                js_urls.add(u)
        try:
            inline = tag.string
        except Exception:
            inline = None
        if inline:
            for u in find_js_refs(inline, base_url):
                js_urls.add(u)

    for tag in soup.find_all("link"):
        href = tag.get("href")
        if not href:
            continue
        u = resolve(base_url, href)
        if u and urlparse(u).path.lower().endswith(".js"):
            js_urls.add(u)

    for tag in soup.find_all("a"):
        href = tag.get("href")
        if not href:
            continue
        u = resolve(base_url, href)
        if not u:
            continue
        if not same_host(base_url, u):
            continue
        low = urlparse(u).path.lower()
        if any(low.endswith(ext) for ext in (
            ".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico",
            ".css", ".pdf", ".zip", ".rar", ".7z", ".mp4", ".mp3",
            ".woff", ".woff2", ".ttf", ".eot", ".xml",
        )):
            continue
        page_urls.add(u.split("#")[0])

    return js_urls, page_urls


# ----------------------------------------------------------------------------
# Host-up check
# ----------------------------------------------------------------------------
def host_is_up(base_url: str) -> bool:
    netloc = urlparse(base_url).netloc

    known = get_known_scheme(netloc)
    if known == "https":
        schemes = ["https", "http"]
    elif known == "http":
        schemes = ["http", "https"]
    else:
        schemes = ["https", "http"]

    for scheme in schemes:
        url = f"{scheme}://{netloc}/"
        try:
            r = get_session().get(
                url,
                timeout=(CONNECT_TIMEOUT, 8),
                allow_redirects=True,
                verify=False,
                stream=True,
            )
            code = r.status_code
            r.close()
            if code < 500:
                remember_scheme(netloc, scheme)
                return True
        except Exception:
            continue
    return False


# ----------------------------------------------------------------------------
# Domain worker
# ----------------------------------------------------------------------------
def process_domain(domain: str, crawl_depth: int, state: State):
    base = normalize_base(domain)
    host = urlparse(base).netloc

    if state.stop.is_set():
        return

    log.info(f"[{host}] checking if up...")
    if not host_is_up(base):
        log.warning(f"[{host}] host appears down — skipping")
        return

    working_scheme = get_known_scheme(host) or "http"
    base = f"{working_scheme}://{host}"
    log.info(f"[{host}] up via {working_scheme} — starting crawl (depth={crawl_depth})")

    deadline = time.time() + DOMAIN_BUDGET_SECONDS

    page_workers = max(2, min(state.workers, 6))
    js_workers = max(2, min(state.workers, 8))

    page_q: Queue = Queue()
    page_q.put((base + "/", 0))

    js_q: Queue = Queue()
    js_active = [0]
    js_active_lock = threading.Lock()
    js_done = threading.Event()

    def _js_enqueue(u: str) -> bool:
        with state.lock:
            if u in state.visited_js:
                return False
            state.visited_js.add(u)
        with js_active_lock:
            js_active[0] += 1
        js_q.put(u)
        return True

    def js_worker():
        while True:
            if state.stop.is_set() and js_q.empty():
                return
            if time.time() > deadline and js_q.empty():
                return
            try:
                js_url = js_q.get(timeout=1.0)
            except Empty:
                if js_done.is_set() and js_q.empty() and js_active[0] == 0:
                    return
                continue

            try:
                log.debug(f"[JS] {js_url}")
                _, text, final_url = safe_get(js_url, max_size=MAX_BODY_SIZE)
                if text:
                    buckets = extract_buckets(text)
                    if buckets:
                        state.writer.add_many(buckets, js_url)

                    more = find_js_refs(text, final_url or js_url)
                    for u in more:
                        _js_enqueue(u)
            except Exception as e:
                log.debug(f"[JS] error on {js_url}: {e}")
            finally:
                with js_active_lock:
                    js_active[0] -= 1
                try:
                    js_q.task_done()
                except Exception:
                    pass

    js_threads = [threading.Thread(target=js_worker, daemon=True)
                  for _ in range(js_workers)]
    for t in js_threads:
        t.start()

    def crawl_page(url, depth):
        if state.stop.is_set() or time.time() > deadline:
            return
        with state.lock:
            if url in state.visited_pages:
                return
            state.visited_pages.add(url)

        log.debug(f"[PAGE d={depth}] {url}")
        _, text, final_url = safe_get(url, max_size=HTML_MAX_SIZE)
        if not text:
            return

        buckets = extract_buckets(text)
        if buckets:
            state.writer.add_many(buckets, url)

        js_urls, page_urls = parse_html(text, final_url or url)

        for j in js_urls:
            _js_enqueue(j)

        if depth < crawl_depth:
            for p in page_urls:
                with state.lock:
                    if p in state.visited_pages:
                        continue
                page_q.put((p, depth + 1))

    inflight = [0]
    inflight_lock = threading.Lock()

    def _run_page(u, d):
        try:
            crawl_page(u, d)
        except Exception as e:
            log.debug(f"[PAGE] error {u}: {e}")
        finally:
            with inflight_lock:
                inflight[0] -= 1

    try:
        with ThreadPoolExecutor(max_workers=page_workers) as pool:
            while True:
                if state.stop.is_set():
                    break
                if time.time() > deadline:
                    log.warning(f"[{host}] time budget exceeded — stopping crawl")
                    break
                try:
                    url, depth = page_q.get(timeout=1.0)
                except Empty:
                    with inflight_lock:
                        if inflight[0] == 0:
                            break
                    continue
                with inflight_lock:
                    inflight[0] += 1
                pool.submit(_run_page, url, depth)
    except Exception as e:
        log.error(f"[{host}] crawler error: {e}")

    js_done.set()

    start = time.time()
    while time.time() - start < JS_DRAIN_DEADLINE:
        with js_active_lock:
            active = js_active[0]
        if js_q.empty() and active == 0:
            break
        time.sleep(0.2)

    for t in js_threads:
        t.join(timeout=5)

    log.info(
        f"[{host}] done — pages={len(state.visited_pages)} "
        f"js={len(state.visited_js)} buckets={len(state.writer.all())}"
    )


# ----------------------------------------------------------------------------
# File loading
# ----------------------------------------------------------------------------
def load_domains(path: str):
    if not os.path.isfile(path):
        log.error(f"list file not found: {path}")
        sys.exit(2)
    out = []
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                out.append(line)
    except Exception as e:
        log.error(f"cannot read {path}: {e}")
        sys.exit(2)
    return out


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(
        prog="s3sef.py",
        description="S3SEF — hunt cloud storage buckets (S3, GCS, Azure, R2) "
                    "from authorized websites by crawling JS + endpoints.",
    )
    ap.add_argument("-l", "--list", required=True, help="file with list of domains")
    ap.add_argument("-c", "--crawl", type=int, default=3,
                    help="page crawl depth (default: 3)")
    ap.add_argument("-o", "--output", default="buckets.txt",
                    help="output file for found buckets (written in real time)")
    ap.add_argument("-t", "--threads", type=int, default=10,
                    help="threads per domain (default: 10)")
    ap.add_argument("-v", "--verbose", action="store_true",
                    help="verbose logging")
    args = ap.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    if args.threads < 1:
        log.error("threads must be >= 1")
        sys.exit(2)
    if args.crawl < 0:
        log.error("crawl depth must be >= 0")
        sys.exit(2)

    domains = load_domains(args.list)
    if not domains:
        log.error("no domains to process")
        sys.exit(2)

    seen = set()
    clean_domains = []
    for d in domains:
        d = d.strip()
        if not d:
            continue
        if not RE_ABSOLUTE.match(d) and not RE_PROTO_REL.match(d):
            d = "http://" + d
        host = urlparse(d).netloc.lower()
        if not host or host in seen:
            continue
        seen.add(host)
        clean_domains.append(d)

    writer = BucketWriter(args.output)
    state = State(workers=args.threads, writer=writer)

    def _sigint(_s, _f):
        log.warning("interrupt — stopping (flushing results)...")
        state.stop.set()

    try:
        signal.signal(signal.SIGINT, _sigint)
    except Exception:
        pass

    log.info(f"loaded {len(clean_domains)} unique domain(s)")
    log.info(f"buckets will be written live to: {args.output}")

    try:
        domain_parallel = max(1, min(len(clean_domains), 6))
        with ThreadPoolExecutor(max_workers=domain_parallel) as pool:
            futures = [pool.submit(process_domain, d, args.crawl, state)
                       for d in clean_domains]
            for f in as_completed(futures):
                try:
                    f.result()
                except Exception as e:
                    log.error(f"domain task error: {e}")
    except KeyboardInterrupt:
        state.stop.set()

    buckets = writer.all()

    print()
    print("=" * 60)
    print(f"  FOUND BUCKETS ({len(buckets)})  ->  {args.output}")
    print("=" * 60)
    if buckets:
        for b in buckets:
            print(f"  [+] https://{b}")
    else:
        print("  (none)")
    print("=" * 60)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[!] aborted")
        sys.exit(130)
    except Exception as e:
        log.error(f"fatal: {e}")
        sys.exit(1)
