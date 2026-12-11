# S3SEF — S3 Storage Endpoint Finder

> **A focused reconnaissance tool that hunts cloud-storage bucket hostnames — AWS S3, Google Cloud Storage, Azure Blob, and Cloudflare R2 — by crawling a website's pages and JavaScript bundles.**

`S3SEF` takes a list of domains you are authorized to test, walks the site (HTML + JS), scans every fetched body with a provider-aware regex, and streams any discovered bucket endpoint hostnames to an output file **in real time** as they're found.

---

## Table of Contents

- [What It Does](#what-it-does)
- [Supported Providers](#supported-providers)
- [Features](#features)
- [How It Works](#how-it-works)
  - [Pipeline Overview](#pipeline-overview)
  - [Stage 1 — Input Normalization](#stage-1--input-normalization)
  - [Stage 2 — Host Liveness & Scheme Detection](#stage-2--host-liveness--scheme-detection)
  - [Stage 3 — Page Crawl (HTML)](#stage-3--page-crawl-html)
  - [Stage 4 — JS Crawl (Recursive)](#stage-4--js-crawl-recursive)
  - [Stage 5 — Bucket Extraction](#stage-5--bucket-extraction)
  - [Stage 6 — Live De-duplication & Write](#stage-6--live-de-duplication--write)
  - [Concurrency Model](#concurrency-model)
  - [Time Budgets](#time-budgets)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [CLI Reference](#cli-reference)
- [Output Format](#output-format)
- [Design Notes](#design-notes)
- [Limitations](#limitations)
- [Legal & Ethical Use](#legal--ethical-use)

---

## What It Does

Modern web apps ship hundreds of JS bundles and thousands of hard-coded URLs. Those bundles frequently reference static assets hosted on cloud object storage — `cdn.s3.amazonaws.com`, `assets.storage.googleapis.com`, `myaccount.blob.core.windows.net`, `acc.r2.cloudflarestorage.com`, etc.

**S3SEF automates the discovery of those references.** It:

1. Accepts a list of target domains.
2. Crawls HTML pages up to a configurable link depth.
3. Parses `<script src>`, inline `<script>`, `<link href>` and other sources to discover JS files.
4. Recursively fetches those JS files and greps them for **nested** JS URLs and bucket references.
5. Streams every unique bucket endpoint hostname it finds to an output file as it happens.

It does **not** verify whether a bucket exists, is public, or is writable — it is a **discovery / enumeration** tool, not an exploitation one.

---

## Supported Providers

| Provider | Endpoint Pattern Matched | Example Host Captured |
| --- | --- | --- |
| **AWS S3** | `*.s3.amazonaws.com` | `my-assets.s3.amazonaws.com` |
| **Google Cloud Storage** | `*.storage.googleapis.com` | `media.storage.googleapis.com` |
| **Azure Blob Storage** | `*.core.windows.net` | `myaccount.blob.core.windows.net` |
| **Cloudflare R2** | `*.r2.cloudflarestorage.com` | `abc123.r2.cloudflarestorage.com` |

> **Note:** Only **virtual-hosted-style** endpoint hostnames are matched. See [Limitations](#limitations) for the path-style and region-specific cases this pattern deliberately misses.

---

## Features

- **Multi-provider** — covers AWS S3, GCS, Azure Blob, and Cloudflare R2 in one pass.
- **HTML + JS crawl** — parses `<script>` tags, inline scripts, `<link>` stylesheets with `.js`, and anchor `<a>` links (same-host only) to build a crawl frontier.
- **Recursive JS discovery** — JS files can reference other JS files; `S3SEF` keeps following those references until the queue drains or a deadline is hit.
- **Scheme-agnostic** — caches the working scheme (`http` vs `https`) per host after a liveness probe and uses it for the rest of the crawl.
- **Live, crash-safe output** — every new bucket host is appended to the output file, flushed, and `fsync`'d immediately. An interrupt never loses discoveries already made.
- **Global de-duplication** — each bucket host is emitted only once across all domains.
- **Content-type-aware fetches** — refuses to download binaries unless the URL ends in `.js`, preventing wasteful downloads.
- **Bounded memory** — hard caps on response bodies (5 MB general, 3 MB HTML), streamed in 16 KB chunks.
- **Per-domain time budget** — a 15-minute soft deadline prevents a single slow host from stalling the run.
- **Graceful SIGINT** — `Ctrl+C` sets a stop flag; pending flushes are preserved.
- **Quiet network layer** — `urllib3` warnings and retry spam are silenced; retries are *disabled* on purpose (see [Design Notes](#design-notes)).

---

## How It Works

### Pipeline Overview

```text
┌──────────────┐
│ domains.txt  │
└──────┬───────┘
       │  normalize + dedupe by netloc
       ▼
┌───────────────────────────┐
│ host_is_up()  per-domain  │  → tries https:// then http://, caches winner
└───────────┬───────────────┘
            ▼
   ┌────────────────────────┐         ┌───────────────────┐
   │   page queue (BFS)     │────────►│  HTML parser      │
   │   depth 0 … crawl_depth│         │  (BeautifulSoup)  │
   └───────────┬────────────┘         └───────┬───────────┘
               │                               │
       same-host <a href>              <script>, <link href>
       (no assets/binary ext)                 │
               │                               ▼
               │                     ┌───────────────────┐
               │                     │    JS  queue      │
               │                     │  (recursive)      │
               │                     └─────────┬─────────┘
               │                               │ find_js_refs()
               │                               ▼ (re-enqueue)
               │                     ┌───────────────────┐
               └────────────────────►│  text bodies      │
                                     └─────────┬─────────┘
                                               │ extract_buckets()
                                               ▼
                                     ┌───────────────────┐
                                     │ BucketWriter      │
                                     │ (dedupe + fsync)  │
                                     └─────────┬─────────┘
                                               ▼
                                         buckets.txt
```

### Stage 1 — Input Normalization

- Reads every non-empty, non-`#` line from the list file.
- Prepends `http://` to bare hostnames (e.g. `example.com` → `http://example.com`).
- De-duplicates by `urlparse(...).netloc` (case-insensitive) so `https://EXAMPLE.com` and `http://example.com` collapse to one job.

### Stage 2 — Host Liveness & Scheme Detection

For each domain, `host_is_up()`:

1. Checks the per-`netloc` scheme cache (from earlier probes or successful fetches).
2. Tries the candidate schemes in a prioritized order (`https` first on a cold cache).
3. Sends a lightweight `GET /` with `allow_redirects=True`.
4. Considers the host **up** if the final status is `< 500`; the working scheme is cached and reused.

If the host is unreachable, the domain is skipped with a warning — the run continues.

### Stage 3 — Page Crawl (HTML)

Pages are processed breadth-first from `base + "/"` at depth `0`:

1. `safe_get()` fetches the page, validating `Content-Type` against a text-like allowlist (`javascript`, `ecmascript`, `json`, `html`, `text`, `xml`, `css`) or a `.js` extension.
2. Body is read in 16 KB chunks and capped at **3 MB** for HTML.
3. `extract_buckets()` runs over the raw body — bucket hosts in page HTML are written immediately.
4. `parse_html()` (BeautifulSoup) extracts:
   - **`<script src>`** → added to JS queue.
   - **inline `<script>` text** → scanned with `find_js_refs()` for JS URLs.
   - **`<link href>`** whose path ends in `.js` → added to JS queue.
   - **`<a href>`** on the **same host**, excluding asset/binary extensions (`.png`, `.css`, `.pdf`, `.zip`, `.mp4`, `.woff2`, etc.) → added to the page queue at `depth + 1`, **only if** `depth < crawl_depth`.

### Stage 4 — JS Crawl (Recursive)

- A pool of JS worker threads drains the JS queue.
- Each JS file is fetched, bucket-extracted, and then re-scanned with `find_js_refs()`.
- Any nested `.js` reference discovered is resolved against the file's final URL and re-enqueued (if not already visited).
- **JS recursion has no explicit depth limit** — it continues until the queue empties, the domain budget expires, or the JS drain deadline elapses.

### Stage 5 — Bucket Extraction

`extract_buckets()` runs the compiled pattern:

```regex
([a-zA-Z0-9._\-]+\.(?:s3\.amazonaws\.com|storage\.googleapis\.com|core\.windows\.net|r2\.cloudflarestorage\.com))
```

- Hostnames are lowercased and stripped of trailing punctuation (`.,;:!?)\"'``).
- Matches with no dot or containing whitespace are rejected.
- Regex is case-insensitive.

### Stage 6 — Live De-duplication & Write

`BucketWriter`:

- Holds a process-wide `seen` set guarded by a `Lock`.
- On any new host, opens the output file in append mode, writes one host per line, then `flush()` + `os.fsync()`.
- Emits a log line: `[+] BUCKET: <host> (from <source-url>)`.
- Output file is **truncated at startup** (open mode `"w"`) so each run starts fresh, then appended to for the rest of the run.

### Concurrency Model

| Layer | Default | Bounds |
| --- | --- | --- |
| Domains in parallel | `min(#domains, 6)` | 1–6 |
| Page workers per domain | `min(--threads, 6)` | ≥ 2 |
| JS workers per domain | `min(--threads, 8)` | ≥ 2 |
| Requests sessions | thread-local | reused per thread |

Each thread gets its own `requests.Session` with a 64-connection pool and **zero retries** (deliberate — see [Design Notes](#design-notes)).

### Time Budgets

| Budget | Value |
| --- | --- |
| Per-domain crawl budget | **900 s** (15 min) |
| JS queue drain deadline after crawl ends | **60 s** |
| Connect timeout | 5 s |
| Read timeout | 12 s (default) |
| Max body size | 5 MB |
| Max HTML size | 3 MB |

---

## Requirements

- **Python 3.8+**
- [`requests`](https://pypi.org/project/requests/)
- [`beautifulsoup4`](https://pypi.org/project/beautifulsoup4/)

No other third-party packages are required.

---

## Installation

```bash
git clone <repo-url> s3sef
cd s3sef
python3 -m pip install requests beautifulsoup4
```

Or drop `s3sef.py` into any directory and install the two dependencies into your current environment.

---

## Usage

```bash
python3 s3sef.py -l domains.txt -c 4 -o output.txt -t 20
```

`domains.txt` — one domain or URL per line, comments with `#` are ignored:

```text
# authorized targets only
example.com
https://another-target.example.org
shop.third-target.net
```

---

## CLI Reference

| Flag | Default | Description |
| --- | --- | --- |
| `-l`, `--list` | **required** | Path to the file containing target domains. |
| `-c`, `--crawl` | `3` | Page crawl depth. Root is depth `0`; children are followed while `depth < crawl`. |
| `-o`, `--output` | `buckets.txt` | Output file for discovered bucket hosts (truncated at start, written live). |
| `-t`, `--threads` | `10` | Upper bound on per-domain worker threads (capped internally at 6 page / 8 JS workers). |
| `-v`, `--verbose` | off | Enables `DEBUG`-level logging (per-URL fetches and errors). |

---

## Output Format

Each discovered bucket endpoint is written as a bare hostname, **one per line**, in the order it was first seen:

```text
assets.s3.amazonaws.com
media.storage.googleapis.com
myaccount.blob.core.windows.net
abc123.r2.cloudflarestorage.com
```

At the end of the run, a summary table is printed to **stdout**:

```text
============================================================
  FOUND BUCKETS (4)  ->  buckets.txt
============================================================
  [+] https://assets.s3.amazonaws.com
  [+] https://media.storage.googleapis.com
  [+] https://myaccount.blob.core.windows.net
  [+] https://abc123.r2.cloudflarestorage.com
============================================================
```

> The **file** holds bare hostnames (no scheme). The **console summary** adds `https://` for readability only.

---

## Design Notes

These choices are intentional and worth understanding before tweaking:

- **Zero retries on HTTP.** `Retry(total=0, connect=0, read=0, ...)` — a host that just sent `RemoteDisconnected` will not be retried into a 12-second stall. Saves hours on noisy targets.
- **`urllib3` loggers are disabled and retry warnings suppressed.** Keeps the console focused on actual findings.
- **Thread-local sessions with a 64-connection pool** avoid the per-request TCP/TLS handshake cost during JS-heavy crawls.
- **TLS verification is disabled (`verify=False`).** This is a recon tool operating on arbitrary domains; certificate failures on misconfigured targets should not abort discovery. Do **not** reuse these sessions for anything security-sensitive.
- **Scheme probing caches the winner per `netloc`**, so a site that only speaks `http` isn't retried over `https` on every subsequent request.
- **Streaming + hard body caps** prevent a single multi-GB JS bundle from exhausting memory.
- **The output file is truncated at startup and `fsync`'d on every write**, so an abort (`Ctrl+C` / SIGINT) never loses discoveries already emitted.

---

## Limitations

`S3SEF` performs **regex-based hostname extraction**, not bucket validation. Be aware:

1. **Virtual-hosted style only.** Path-style URLs like `https://s3.amazonaws.com/my-bucket/...` and `https://storage.googleapis.com/my-bucket/...` are **not** matched, because the regex requires a subdomain before the endpoint.
2. **Single endpoint per provider.** Only the four canonical endpoints are matched. **Region-specific** S3 endpoints (`s3-us-west-2.amazonaws.com`, `s3.eu-west-1.amazonaws.com`, `s3.amazonaws.com.cn`), custom CloudFront / CDN domains fronting S3, and custom Azure / R2 domains are **missed**.
3. **No existence / permission checks.** A match only means the hostname was *referenced*; it does not confirm the bucket exists, is readable, or is public. False positives (dead references, placeholders in source maps) are common.
4. **No content enumeration.** The tool does not list, download, or test objects.
5. **JS recursion is unbounded.** Large apps with deep JS graphs can consume the full per-domain 15-minute budget.
6. **Same-host filter only applies to `<a>` links.** JS references are followed cross-domain (which is the point — CDN bundles live elsewhere).
7. **`Content-Type` gate.** A `.js` file served with `text/plain` is still fetched (extension fallback), but an HTML page served with a non-text content type is skipped.
8. **Rate limits / WAFs.** No jitter, no proxy rotation, no user-agent rotation beyond a single Chrome UA. Aggressive targets may block you mid-crawl; that is out of scope.

---

## Legal & Ethical Use

> **S3SEF is for authorized security testing and asset discovery only.**

Run it **only** against domains you own or have **explicit written permission** to assess. Crawling a site you don't control, fetching its JS, and recording its storage endpoints may violate terms of service, computer-misuse laws, or privacy regulations depending on jurisdiction. The tool disables TLS verification and spoofs a browser UA — both of which increase the burden on you to ensure you are acting within scope.

**The authors assume no liability for misuse.** You are responsible for the targets you feed it.
