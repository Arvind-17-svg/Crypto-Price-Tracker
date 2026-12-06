"""Settings.

Lambda reads environment variables only (Terraform sets them from config/pipeline.yaml).
Local scripts load config/pipeline.yaml and convert it to the same environment-variable names,
so both paths go through IngestSettings.from_env and can't drift apart.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "pipeline.yaml"


def _csv(value: str) -> tuple[str, ...]:
    return tuple(part.strip() for part in value.split(",") if part.strip())


@dataclass(frozen=True)
class IngestSettings:
    source_base_url: str
    product_types: tuple[str, ...]
    drop_fields: tuple[str, ...]
    lag_days: int
    max_records_per_run: int
    max_total_records: int
    bronze_prefix: str
    bucket: str | None = None  # None when running locally against a folder

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> IngestSettings:
        env = os.environ if env is None else env
        prefix = env.get("BRONZE_PREFIX", "bronze/complaints/")
        return cls(
            source_base_url=env["NHTSA_BASE_URL"].rstrip("/"),
            product_types=_csv(env.get("PRODUCT_TYPES", "V")),
            drop_fields=_csv(env.get("DROP_FIELDS", "")),
            lag_days=int(env.get("INGEST_LAG_DAYS", "7")),
            max_records_per_run=int(env.get("MAX_RECORDS_PER_RUN", "500")),
            max_total_records=int(env.get("MAX_TOTAL_RECORDS", "5000")),
            bronze_prefix=prefix if prefix.endswith("/") else prefix + "/",
            bucket=env.get("LAKE_BUCKET") or None,
        )


def pipeline_yaml_to_env(cfg: Mapping[str, Any]) -> dict[str, str]:
    """Map config/pipeline.yaml to the env var names Lambda uses (mirrored in infra/main/lambda.tf)."""
    source, ingest, lake = cfg["source"], cfg["ingest"], cfg["lake"]
    return {
        "NHTSA_BASE_URL": str(source["base_url"]),
        "PRODUCT_TYPES": ",".join(source["product_types"]),
        "DROP_FIELDS": ",".join(source["drop_fields"]),
        "INGEST_LAG_DAYS": str(ingest["lag_days"]),
        "MAX_RECORDS_PER_RUN": str(ingest["max_records_per_run"]),
        "MAX_TOTAL_RECORDS": str(ingest["max_total_records"]),
        "BRONZE_PREFIX": str(lake["bronze_prefix"]),
    }


def load_pipeline_yaml(path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    import yaml  # noqa: PLC0415 - local scripts only; Lambda has no YAML library and doesn't need one

    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh)
