"""Run ingestion locally, writing to a folder instead of S3 (no AWS needed).

python -m ingest --date-received 2026-11-17
python -m ingest --run-date 2026-11-26              # applies the lag from config/pipeline.yaml
python -m ingest --date-received 2026-11-17 --zip data/raw/COMPLAINTS_RECEIVED_2025-2026.zip
"""

from __future__ import annotations

import argparse
import json
import uuid
from datetime import date
from pathlib import Path

from common.config import REPO_ROOT, IngestSettings, load_pipeline_yaml, pipeline_yaml_to_env
from common.storage import LocalStorage
from ingest import handler, nhtsa


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date-received", help="exact received date (YYYY-MM-DD)")
    group.add_argument("--run-date", help="run date; processes run_date - lag_days")
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "data" / "local-lake", help="output folder")
    parser.add_argument("--zip", type=Path, help="use an already-downloaded NHTSA zip instead of downloading")
    args = parser.parse_args()

    settings = IngestSettings.from_env(pipeline_yaml_to_env(load_pipeline_yaml()))
    event = {"date_received": args.date_received} if args.date_received else {"run_date": args.run_date}
    day = handler.resolve_day(event, settings.lag_days)

    fetch: handler.Fetcher = nhtsa.fetch_chunk_for
    if args.zip:
        local_zip = args.zip.resolve()

        def fetch_local(_day: date, _base: str, _workdir: Path) -> nhtsa.DownloadedFile:
            return nhtsa.DownloadedFile(url=local_zip.as_uri(), path=local_zip, last_modified=None)

        fetch = fetch_local

    summary = handler.run(day, settings, LocalStorage(args.out), run_id=f"local-{uuid.uuid4()}", fetch=fetch)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
