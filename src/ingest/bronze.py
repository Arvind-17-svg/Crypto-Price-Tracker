"""Bronze layout for one received date.

    <bronze_prefix>date_received=YYYY-MM-DD/part-000.jsonl.gz   one JSON object per source row
    <bronze_prefix>date_received=YYYY-MM-DD/_manifest.json      counts and provenance, written last

The manifest is written after the data, so its presence means the day is complete.
"""

from __future__ import annotations

import gzip
import json
from datetime import date
from typing import Any

from common.storage import Storage

DATA_FILE = "part-000.jsonl.gz"
MANIFEST_FILE = "_manifest.json"


def day_prefix(bronze_prefix: str, day: date) -> str:
    return f"{bronze_prefix}date_received={day.isoformat()}/"


def encode_jsonl_gz(rows: list[dict[str, str]]) -> bytes:
    """Deterministic bytes: sorted keys and a fixed gzip timestamp, so identical rows give identical files."""
    body = "".join(json.dumps(r, sort_keys=True, ensure_ascii=False) + "\n" for r in rows)
    return gzip.compress(body.encode("utf-8"), mtime=0)


def decode_jsonl_gz(data: bytes) -> list[dict[str, str]]:
    # Split on "\n" only. str.splitlines() also splits on U+2028, U+0085 and others, which json.dumps
    # leaves unescaped inside strings, and real NHTSA narratives contain U+2028.
    return [json.loads(line) for line in gzip.decompress(data).decode("utf-8").split("\n") if line]


def write_day(
    storage: Storage, bronze_prefix: str, day: date, rows: list[dict[str, str]], manifest: dict[str, Any]
) -> list[str]:
    """Replace the day's folder: delete what's there, write data, then the manifest."""
    prefix = day_prefix(bronze_prefix, day)
    storage.delete_prefix(prefix)
    data_key, manifest_key = prefix + DATA_FILE, prefix + MANIFEST_FILE
    storage.put(data_key, encode_jsonl_gz(rows))
    storage.put(manifest_key, json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8"))
    return [data_key, manifest_key]


def complaints_already_ingested(storage: Storage, bronze_prefix: str, exclude_day: date) -> int:
    """Sum complaint counts from all manifests except `exclude_day` (that day is about to be replaced)."""
    skip = day_prefix(bronze_prefix, exclude_day)
    total = 0
    for key in storage.list_keys(bronze_prefix):
        if key.endswith("/" + MANIFEST_FILE) and not key.startswith(skip):
            total += int(json.loads(storage.get(key))["complaints_selected"])
    return total
