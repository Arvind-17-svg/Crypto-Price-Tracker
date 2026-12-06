"""Bronze rows -> silver records: one record per complaint (ODINO).

Pure Python, so it's unit-tested without Spark or AWS. The Glue job (glue_job.py) only does I/O:
it reads one bronze day, calls build_silver_rows(), and MERGEs the result into the Iceberg table.

Why not Spark DataFrame transforms? A day is at most a few hundred complaints, so the transform
runs comfortably on the Glue driver, and keeping it in plain Python makes every rule testable.
At real scale this would move into DataFrame operations; the MERGE step would stay the same.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

# Column order = table schema (Spark/Iceberg types). record_hash covers every column except
# itself and ingested_at, so a rerun with unchanged source data changes nothing.
SILVER_COLUMNS: tuple[tuple[str, str], ...] = (
    ("complaint_id", "bigint"),
    ("date_received", "date"),
    ("mfr_name", "string"),
    ("make", "string"),
    ("model", "string"),
    ("model_year", "int"),
    ("components", "array<string>"),
    ("component_groups", "array<string>"),
    ("crash", "boolean"),
    ("fire", "boolean"),
    ("injured", "int"),
    ("deaths", "int"),
    ("state", "string"),
    ("miles", "int"),
    ("vehicle_speed", "int"),
    ("narrative", "string"),
    ("record_hash", "string"),
    ("ingested_at", "timestamp"),
)
COLUMN_NAMES = tuple(name for name, _ in SILVER_COLUMNS)
_NOT_HASHED = {"record_hash", "ingested_at"}


# ---- Component taxonomy -------------------------------------------------------------------------


@dataclass(frozen=True)
class ComponentMap:
    """Raw NHTSA top-level component name -> component group (from config/components.yaml)."""

    lookup: Mapping[str, str]
    fallback: str

    @classmethod
    def from_config(cls, cfg: Mapping[str, Any]) -> ComponentMap:
        lookup = {raw: group for group, names in cfg["groups"].items() for raw in names}
        return cls(lookup=lookup, fallback=cfg["fallback_group"])

    def group(self, top: str) -> str | None:
        """The group for a top-level name, or None if the name isn't in the config."""
        return self.lookup.get(top)


def top_level(compdesc: str) -> str:
    """'ENGINE:COOLING SYSTEM' -> 'ENGINE'."""
    return compdesc.split(":", 1)[0].strip()


# ---- Field parsing (bronze values are the strings NHTSA published) --------------------------------


def _int(value: str) -> int | None:
    value = value.strip()
    return int(value) if value.isdigit() else None


def _positive(value: str) -> int | None:
    """NHTSA writes 0 for 'not provided' in numeric fields (CMPL.txt change log, 2021), so 0 -> None."""
    number = _int(value)
    return number if number else None


def _yes(value: str) -> bool:
    return value.strip().upper() == "Y"


def _date(value: str) -> date | None:
    value = value.strip()
    if len(value) != 8 or not value.isdigit():
        return None
    return date(int(value[:4]), int(value[4:6]), int(value[6:]))


def _model_year(value: str) -> int | None:
    year = _int(value)
    return None if year in (None, 9999) else year


# ---- Records ---------------------------------------------------------------------------------------


def record_hash(record: Mapping[str, Any]) -> str:
    content = {k: v for k, v in record.items() if k not in _NOT_HASHED}
    payload = json.dumps(content, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def complaint_record(
    rows: list[Mapping[str, str]], cmap: ComponentMap, ingested_at: datetime, unmapped: Counter
) -> dict[str, Any]:
    """Collapse one complaint's component rows. Vehicle and narrative fields are identical across
    a complaint's rows (checked on 145,502 complaints), so they're taken from the first row."""
    first = rows[0]
    components = sorted({r["COMPDESC"].strip() for r in rows if r["COMPDESC"].strip()})
    groups: set[str] = set()
    for comp in components:
        group = cmap.group(top_level(comp))
        if group is None:
            unmapped[top_level(comp)] += 1
            group = cmap.fallback
        groups.add(group)

    record: dict[str, Any] = {
        "complaint_id": int(first["ODINO"]),
        "date_received": _date(first["LDATE"]),
        "mfr_name": first["MFR_NAME"].strip() or None,
        "make": first["MAKETXT"].strip() or None,
        "model": first["MODELTXT"].strip() or None,
        "model_year": _model_year(first["YEARTXT"]),
        "components": components,
        "component_groups": sorted(groups) or [cmap.fallback],
        "crash": any(_yes(r["CRASH"]) for r in rows),
        "fire": any(_yes(r["FIRE"]) for r in rows),
        "injured": max(_int(r["INJURED"]) or 0 for r in rows),
        "deaths": max(_int(r["DEATHS"]) or 0 for r in rows),
        "state": first["STATE"].strip() or None,
        "miles": _positive(first["MILES"]),
        "vehicle_speed": _positive(first["VEH_SPEED"]),
        "narrative": first["CDESCR"],  # kept as-is, including NHTSA's [XXX] redactions
    }
    record["record_hash"] = record_hash(record)
    record["ingested_at"] = ingested_at
    return record


def build_silver_rows(
    bronze_rows: Iterable[Mapping[str, str]], cmap: ComponentMap, ingested_at: datetime
) -> tuple[list[dict[str, Any]], Counter]:
    """One record per ODINO, sorted by complaint_id. Also returns component names missing from
    config/components.yaml (they map to the fallback group), so new NHTSA names get noticed."""
    by_complaint: dict[str, list[Mapping[str, str]]] = defaultdict(list)
    for row in bronze_rows:
        by_complaint[row["ODINO"]].append(row)
    unmapped: Counter = Counter()
    records = [
        complaint_record(rows, cmap, ingested_at, unmapped)
        for _, rows in sorted(by_complaint.items(), key=lambda kv: int(kv[0]))
    ]
    return records, unmapped


def as_tuple(record: Mapping[str, Any]) -> tuple:
    return tuple(record[name] for name in COLUMN_NAMES)


# ---- SQL (Spark SQL with Iceberg extensions) -------------------------------------------------------


def schema_ddl() -> str:
    return ", ".join(f"{name} {typ}" for name, typ in SILVER_COLUMNS)


def create_table_sql(table: str, location: str) -> str:
    """Idempotent: creates the Iceberg table on the first run only. Partitioned by month (a day is
    small, so daily partitions would mean many tiny files)."""
    return (
        f"CREATE TABLE IF NOT EXISTS {table} ({schema_ddl()}) "
        f"USING iceberg PARTITIONED BY (months(date_received)) LOCATION '{location}' "
        "TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='copy-on-write')"
    )


def changed_rows_sql(table: str, source: str) -> str:
    """Incoming rows that are new or whose content changed. Empty on a rerun of unchanged data, in
    which case the job skips the MERGE entirely (no new Iceberg snapshot)."""
    return (
        f"SELECT s.* FROM {source} s LEFT JOIN {table} t ON t.complaint_id = s.complaint_id "
        "WHERE t.complaint_id IS NULL OR t.record_hash <> s.record_hash"
    )


def merge_sql(table: str, source: str) -> str:
    return (
        f"MERGE INTO {table} t USING {source} s ON t.complaint_id = s.complaint_id "
        "WHEN MATCHED AND t.record_hash <> s.record_hash THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
