"""Ingest Lambda: one received date of NHTSA vehicle complaints -> bronze.

Event (one of):
    {"run_date": "2026-11-26"}       scheduled runs; processes run_date - INGEST_LAG_DAYS
    {"date_received": "2026-11-17"}  backfills; processes exactly that date

EventBridge Scheduler passes run_date from <aws.scheduler.scheduled-time>, so the date never comes
from the clock inside the function, and reruns of the same event process the same day.
"""

from __future__ import annotations

import tempfile
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from common.config import IngestSettings
from common.logs import get_logger
from common.storage import S3Storage, Storage
from ingest import bronze, nhtsa

log = get_logger("ingest")

Fetcher = Callable[[date, str, Path], nhtsa.DownloadedFile]


def resolve_day(event: Mapping[str, Any], lag_days: int) -> date:
    if event.get("date_received"):
        return date.fromisoformat(str(event["date_received"])[:10])
    if event.get("run_date"):
        return date.fromisoformat(str(event["run_date"])[:10]) - timedelta(days=lag_days)
    raise ValueError('Event must include "run_date" or "date_received" (YYYY-MM-DD).')


def run(
    day: date,
    settings: IngestSettings,
    storage: Storage,
    *,
    run_id: str,
    fetch: Fetcher = nhtsa.fetch_chunk_for,
    workdir: Path | None = None,
) -> dict[str, Any]:
    already = bronze.complaints_already_ingested(storage, settings.bronze_prefix, exclude_day=day)
    remaining = settings.max_total_records - already
    if remaining <= 0:
        summary = {"status": "skipped_total_cap", "date_received": day.isoformat(), "already": already}
        log.warning("Total complaint cap reached; nothing written", extra=summary)
        return summary

    with tempfile.TemporaryDirectory(dir=workdir) as tmp:
        source = fetch(day, settings.source_base_url, Path(tmp))
        stats = nhtsa.ParseStats()
        rows = nhtsa.rows_for_day(
            nhtsa.iter_rows(source.path, stats), day, settings.product_types, settings.drop_fields
        )

    cap = min(settings.max_records_per_run, remaining)
    selected, available = nhtsa.cap_complaints(rows, cap)
    complaints_selected = len({r["ODINO"] for r in selected})

    manifest = {
        "date_received": day.isoformat(),
        "run_id": run_id,
        "ingested_at": datetime.now(UTC).isoformat(timespec="seconds"),  # metadata only
        "source_url": source.url,
        "source_last_modified": source.last_modified,
        "product_types": list(settings.product_types),
        "dropped_fields": list(settings.drop_fields),
        "source_rows_read": stats.rows_read,
        "source_rows_malformed": stats.rows_malformed,
        "rows_for_day": len(rows),
        "rows_written": len(selected),
        "complaints_available": available,
        "complaints_selected": complaints_selected,
        "cap_applied": cap,
    }
    keys = bronze.write_day(storage, settings.bronze_prefix, day, selected, manifest)
    summary = {"status": "ok", "keys": keys, **{k: v for k, v in manifest.items() if k != "dropped_fields"}}
    log.info("Bronze day written", extra=summary)
    if stats.rows_malformed:
        log.warning("Malformed source rows skipped", extra={"count": stats.rows_malformed})
    if available == 0:
        log.warning("No complaints for this date (too recent, or a gap in NHTSA data?)", extra=summary)
    return summary


def lambda_handler(event: Mapping[str, Any], context: Any) -> dict[str, Any]:
    settings = IngestSettings.from_env()
    if not settings.bucket:
        raise RuntimeError("LAKE_BUCKET is not set")
    day = resolve_day(event, settings.lag_days)
    run_id = getattr(context, "aws_request_id", None) or str(uuid.uuid4())
    return run(day, settings, S3Storage(settings.bucket), run_id=run_id)
