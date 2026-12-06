"""NHTSA ODI complaints flat file: locate, download, parse, filter.

Layout: https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt (51 tab-delimited fields, no header, UTF-8).
Files are split into 5-year chunks by received date. The current chunk is named after the latest year
published so far (e.g. COMPLAINTS_RECEIVED_2025-2026.zip during 2026), so we try candidate names.
"""

from __future__ import annotations

import io
import random
import ssl
import time
import urllib.error
import urllib.request
import zipfile
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

# Field order from CMPL.txt (fields 50-51 added 2026-04-30).
FIELDS: tuple[str, ...] = (
    "CMPLID", "ODINO", "MFR_NAME", "MAKETXT", "MODELTXT", "YEARTXT", "CRASH", "FAILDATE", "FIRE",
    "INJURED", "DEATHS", "COMPDESC", "CITY", "STATE", "VIN", "DATEA", "LDATE", "MILES", "OCCURENCES",
    "CDESCR", "CMPL_TYPE", "POLICE_RPT_YN", "PURCH_DT", "ORIG_OWNER_YN", "ANTI_BRAKES_YN",
    "CRUISE_CONT_YN", "NUM_CYLS", "DRIVE_TRAIN", "FUEL_SYS", "FUEL_TYPE", "TRANS_TYPE", "VEH_SPEED",
    "DOT", "TIRE_SIZE", "LOC_OF_TIRE", "TIRE_FAIL_TYPE", "ORIG_EQUIP_YN", "MANUF_DT", "SEAT_TYPE",
    "RESTRAINT_TYPE", "DEALER_NAME", "DEALER_TEL", "DEALER_CITY", "DEALER_STATE", "DEALER_ZIP",
    "PROD_TYPE", "REPAIRED_YN", "MEDICAL_ATTN", "VEHICLES_TOWED_YN", "STATE_OF_INCIDENT",
    "VEHICLE_OPERATOR",
)  # fmt: skip

FIRST_CHUNK_YEAR = 1995  # chunks: 1995-1999, ..., 2020-2024, 2025-2029
USER_AGENT = "complaints-platform/0.1 (data engineering portfolio project)"


class SourceNotFoundError(RuntimeError):
    """No candidate file exists for the requested date."""


# ---- Locating the file ------------------------------------------------------------------------------


def chunk_start_year(year: int) -> int:
    return year - (year - FIRST_CHUNK_YEAR) % 5


def candidate_file_names(day: date) -> list[str]:
    """File names that could contain `day`, most likely first.

    A finished chunk is named start-(start+4). The current chunk is named start-<latest year so far>,
    which is at least day.year. So try end years from start+4 down to day.year.
    """
    start = chunk_start_year(day.year)
    return [f"COMPLAINTS_RECEIVED_{start}-{end}.zip" for end in range(start + 4, day.year - 1, -1)]


# ---- HTTP with retries -------------------------------------------------------------------------------


def _ssl_context() -> ssl.SSLContext:
    """System CA store (works in Lambda). Locally, prefer certifi's bundle when it's installed, because
    the python.org macOS build ships without root certificates."""
    try:
        import certifi  # noqa: PLC0415 - optional, local only

        return ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        return ssl.create_default_context()


_SSL_CONTEXT = _ssl_context()


def _request(url: str, method: str, timeout: float):
    req = urllib.request.Request(url, method=method, headers={"User-Agent": USER_AGENT})
    return urllib.request.urlopen(req, timeout=timeout, context=_SSL_CONTEXT)


def _with_retries(fn, *, attempts: int, base_delay: float, sleep=time.sleep):
    """Retry on network errors and 5xx/429 with exponential backoff + jitter.
    Not retried: 4xx such as 404, and certificate errors (retrying can't fix them)."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except urllib.error.HTTPError as err:
            retryable = err.code == 429 or err.code >= 500
            if not retryable or attempt == attempts:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as err:
            reason = getattr(err, "reason", None)
            if isinstance(reason, ssl.SSLCertVerificationError) or attempt == attempts:
                raise
        sleep(base_delay * 2 ** (attempt - 1) + random.uniform(0, base_delay))
    raise AssertionError("unreachable")


def url_exists(url: str, *, attempts: int = 4, base_delay: float = 2.0, sleep=time.sleep) -> bool:
    def head() -> bool:
        try:
            with _request(url, "HEAD", timeout=30):
                return True
        except urllib.error.HTTPError as err:
            if err.code in (403, 404):  # S3/CloudFront return 403 or 404 for missing objects
                return False
            raise

    return _with_retries(head, attempts=attempts, base_delay=base_delay, sleep=sleep)


@dataclass(frozen=True)
class DownloadedFile:
    url: str
    path: Path
    last_modified: str | None


def download(url: str, dest: Path, *, attempts: int = 4, base_delay: float = 2.0) -> DownloadedFile:
    def fetch() -> DownloadedFile:
        tmp = dest.with_suffix(dest.suffix + ".part")
        with _request(url, "GET", timeout=120) as resp, tmp.open("wb") as fh:
            while chunk := resp.read(1 << 20):
                fh.write(chunk)
            last_modified = resp.headers.get("Last-Modified")
        tmp.replace(dest)
        return DownloadedFile(url=url, path=dest, last_modified=last_modified)

    dest.parent.mkdir(parents=True, exist_ok=True)
    return _with_retries(fetch, attempts=attempts, base_delay=base_delay)


def fetch_chunk_for(day: date, base_url: str, workdir: Path) -> DownloadedFile:
    """Find and download the chunk file that contains `day`."""
    for name in candidate_file_names(day):
        url = f"{base_url}/{name}"
        if url_exists(url):
            return download(url, workdir / name)
    raise SourceNotFoundError(f"No NHTSA complaints file found for {day} (tried {candidate_file_names(day)})")


# ---- Parsing and filtering -----------------------------------------------------------------------------


@dataclass
class ParseStats:
    rows_read: int = 0
    rows_malformed: int = 0


def iter_rows(zip_path: Path, stats: ParseStats | None = None) -> Iterator[dict[str, str]]:
    """Stream rows from the zip without loading the whole file into memory."""
    stats = stats if stats is not None else ParseStats()
    with zipfile.ZipFile(zip_path) as zf:
        member = next(n for n in zf.namelist() if n.lower().endswith(".txt"))
        with zf.open(member) as raw:
            for raw_line in io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="\n"):
                line = raw_line.rstrip("\r\n")
                if not line:
                    continue
                stats.rows_read += 1
                values = line.split("\t")
                if len(values) != len(FIELDS):
                    stats.rows_malformed += 1
                    continue
                yield dict(zip(FIELDS, values, strict=True))


def rows_for_day(
    rows: Iterable[dict[str, str]],
    day: date,
    product_types: Iterable[str],
    drop_fields: Iterable[str],
) -> list[dict[str, str]]:
    """Keep rows received on `day` (LDATE) for the given product types, minus personal-data fields."""
    ldate = day.strftime("%Y%m%d")
    types = set(product_types)
    drop = set(drop_fields)
    return [
        {k: v for k, v in row.items() if k not in drop}
        for row in rows
        if row["LDATE"] == ldate and row["PROD_TYPE"] in types
    ]


def _int_or_max(value: str) -> int:
    return int(value) if value.isdigit() else 2**63


def cap_complaints(rows: list[dict[str, str]], max_complaints: int) -> tuple[list[dict[str, str]], int]:
    """Keep the first `max_complaints` complaints by numeric ODINO, with all their component rows.

    Deterministic regardless of input order, so a rerun selects the same complaints.
    Returns (selected rows sorted by ODINO then CMPLID, number of complaints available).
    """
    odinos = sorted({r["ODINO"] for r in rows}, key=_int_or_max)
    keep = set(odinos[: max(max_complaints, 0)])
    selected = [r for r in rows if r["ODINO"] in keep]
    selected.sort(key=lambda r: (_int_or_max(r["ODINO"]), _int_or_max(r["CMPLID"])))
    return selected, len(odinos)
