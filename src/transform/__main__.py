"""Preview the silver transform locally (no Spark, no AWS): reads a local bronze day, prints a summary
and writes the silver records as JSON lines.

    python -m transform --date-received 2026-11-16              # after: python -m ingest --date-received ...
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

import yaml

from common.config import REPO_ROOT, load_pipeline_yaml
from common.storage import LocalStorage
from ingest import bronze
from transform import silver


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--date-received", required=True, help="YYYY-MM-DD")
    parser.add_argument("--lake", type=Path, default=REPO_ROOT / "data" / "local-lake")
    args = parser.parse_args()

    cfg = load_pipeline_yaml()
    day = date.fromisoformat(args.date_received)
    storage = LocalStorage(args.lake)
    prefix = bronze.day_prefix(cfg["lake"]["bronze_prefix"], day)
    rows = bronze.decode_jsonl_gz(storage.get(prefix + bronze.DATA_FILE))
    components = yaml.safe_load((REPO_ROOT / "config" / "components.yaml").read_text(encoding="utf-8"))
    records, unmapped = silver.build_silver_rows(
        rows, silver.ComponentMap.from_config(components), ingested_at=datetime.now(UTC)
    )

    out = args.lake / "silver-preview" / f"date_received={day.isoformat()}.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(json.dumps(r, default=str) + "\n" for r in records), encoding="utf-8")

    groups = Counter(g for r in records for g in r["component_groups"])
    summary = {
        "date_received": day.isoformat(),
        "bronze_rows": len(rows),
        "complaints": len(records),
        "multi_group_complaints": sum(1 for r in records if len(r["component_groups"]) > 1),
        "crash": sum(r["crash"] for r in records),
        "fire": sum(r["fire"] for r in records),
        "injured_any": sum(1 for r in records if r["injured"]),
        "unmapped_components": dict(unmapped),
        "groups": dict(groups.most_common()),
        "written_to": str(out.relative_to(REPO_ROOT)),
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
