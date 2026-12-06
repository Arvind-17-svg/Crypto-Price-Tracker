"""Silver transform: one record per complaint, null rules, component mapping, and MERGE idempotency.

The MERGE tests run the same SQL the Glue job sends to Spark, on DuckDB, so "a rerun changes nothing"
is checked locally without Spark, Java or AWS.
"""

from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime

import duckdb
import pytest
import yaml

from common.config import REPO_ROOT
from conftest import make_row
from ingest import nhtsa
from transform import silver

T1 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
T2 = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
D = "20261117"


def bronze_row(odino: str, cmplid: str, compdesc: str = "ENGINE", **overrides: str) -> dict[str, str]:
    row = dict(zip(nhtsa.FIELDS, make_row(odino, cmplid, D, compdesc, **overrides), strict=True))
    for field in ("VEHICLE_OPERATOR", "DEALER_TEL"):  # bronze never has these
        row.pop(field)
    return row


@pytest.fixture(scope="module")
def cmap() -> silver.ComponentMap:
    cfg = yaml.safe_load((REPO_ROOT / "config" / "components.yaml").read_text(encoding="utf-8"))
    return silver.ComponentMap.from_config(cfg)


@pytest.fixture
def rows() -> list[dict[str, str]]:
    return [
        bronze_row("11700010", "4", "ELECTRICAL SYSTEM", CRASH="Y", INJURED="2"),
        bronze_row("11700010", "3", "ENGINE AND ENGINE COOLING:ENGINE"),
        bronze_row("11700010", "5", "ENGINE:COOLING SYSTEM"),
        bronze_row("9", "1", "AIR BAGS", YEARTXT="9999", MILES="0", VEH_SPEED="0", STATE=""),
        bronze_row("11700002", "2", "BRAND NEW NHTSA NAME:SUB", FIRE="Y", MILES="42000", VEH_SPEED="65"),
    ]


# ---- Records -------------------------------------------------------------------------------------


def test_one_record_per_complaint_sorted_by_numeric_id(rows, cmap):
    records, _ = silver.build_silver_rows(rows, cmap, T1)
    assert [r["complaint_id"] for r in records] == [9, 11700002, 11700010]


def test_component_rows_collapse_into_arrays(rows, cmap):
    records, _ = silver.build_silver_rows(rows, cmap, T1)
    multi = records[-1]
    assert multi["components"] == [
        "ELECTRICAL SYSTEM",
        "ENGINE AND ENGINE COOLING:ENGINE",
        "ENGINE:COOLING SYSTEM",
    ]
    # ENGINE and ENGINE AND ENGINE COOLING both map to the ENGINE group: listed once
    assert multi["component_groups"] == ["ELECTRICAL SYSTEM", "ENGINE"]


def test_flags_and_counts_use_any_row(rows, cmap):
    multi = silver.build_silver_rows(rows, cmap, T1)[0][-1]
    assert multi["crash"] is True
    assert multi["fire"] is False
    assert multi["injured"] == 2
    assert multi["deaths"] == 0


def test_unknown_values_become_null(rows, cmap):
    first = silver.build_silver_rows(rows, cmap, T1)[0][0]
    assert first["model_year"] is None  # 9999 = unknown
    assert first["miles"] is None  # 0 = not provided
    assert first["vehicle_speed"] is None
    assert first["state"] is None
    assert first["date_received"] == date(2026, 11, 17)


def test_real_values_are_parsed(rows, cmap):
    rec = silver.build_silver_rows(rows, cmap, T1)[0][1]
    assert (rec["model_year"], rec["miles"], rec["vehicle_speed"]) == (2016, 42000, 65)
    assert rec["fire"] is True


def test_unmapped_component_goes_to_fallback_and_is_reported(rows, cmap):
    records, unmapped = silver.build_silver_rows(rows, cmap, T1)
    assert records[1]["component_groups"] == ["UNKNOWN OR OTHER"]
    assert unmapped == Counter({"BRAND NEW NHTSA NAME": 1})


def test_narrative_kept_as_is_and_personal_fields_excluded(rows, cmap):
    rec = silver.build_silver_rows(rows, cmap, T1)[0][0]
    assert rec["narrative"] == "Narrative for 9 [XXX]"  # redaction untouched
    assert tuple(rec) == silver.COLUMN_NAMES  # nothing else, so no VIN, CITY or dealer fields


def test_record_hash_ignores_ingested_at_but_tracks_content(rows, cmap):
    a = silver.build_silver_rows(rows, cmap, T1)[0]
    b = silver.build_silver_rows(rows, cmap, T2)[0]
    assert [r["record_hash"] for r in a] == [r["record_hash"] for r in b]

    rows[3]["CDESCR"] = "Edited by NHTSA"
    c = silver.build_silver_rows(rows, cmap, T1)[0]
    assert c[0]["record_hash"] != a[0]["record_hash"]
    assert c[1]["record_hash"] == a[1]["record_hash"]


def test_component_order_in_bronze_does_not_change_the_hash(rows, cmap):
    a = silver.build_silver_rows(rows, cmap, T1)[0]
    b = silver.build_silver_rows(list(reversed(rows)), cmap, T1)[0]
    assert [r["record_hash"] for r in a] == [r["record_hash"] for r in b]


# ---- Component config ------------------------------------------------------------------------------


def test_components_yaml_maps_each_raw_name_once():
    cfg = yaml.safe_load((REPO_ROOT / "config" / "components.yaml").read_text(encoding="utf-8"))
    names = [raw for raws in cfg["groups"].values() for raw in raws]
    assert len(names) == len(set(names))
    assert cfg["fallback_group"] in cfg["groups"]


# ---- SQL + MERGE (run on DuckDB) -------------------------------------------------------------------

DUCK_TYPES = {
    "bigint": "BIGINT",
    "date": "DATE",
    "string": "VARCHAR",
    "int": "INTEGER",
    "boolean": "BOOLEAN",
    "array<string>": "VARCHAR[]",
    "timestamp": "TIMESTAMPTZ",
}


def load(con: duckdb.DuckDBPyConnection, name: str, records: list[dict]) -> None:
    cols = ", ".join(f"{c} {DUCK_TYPES[t]}" for c, t in silver.SILVER_COLUMNS)
    con.execute(f"CREATE OR REPLACE TABLE {name} ({cols})")
    if not records:
        return
    marks = ", ".join("?" for _ in silver.COLUMN_NAMES)
    con.executemany(f"INSERT INTO {name} VALUES ({marks})", [list(silver.as_tuple(r)) for r in records])


def merge_day(con, records) -> int:
    """What glue_job.py does: stage, keep only new/changed rows, MERGE them. Returns rows merged."""
    load(con, "incoming", records)
    changed_sql = f"SELECT complaint_id FROM ({silver.changed_rows_sql('silver', 'incoming')})"
    changed_ids = {row[0] for row in con.execute(changed_sql).fetchall()}
    if changed_ids:
        # Like the job: the MERGE source comes from in-memory rows, never from a query on the target.
        load(con, "changed", [r for r in records if r["complaint_id"] in changed_ids])
        con.execute(silver.merge_sql("silver", "changed"))
    return len(changed_ids)


@pytest.fixture
def con():
    c = duckdb.connect()
    load(c, "silver", [])
    yield c
    c.close()


def snapshot(con) -> list[tuple]:
    return con.execute("SELECT * FROM silver ORDER BY complaint_id").fetchall()


def test_first_load_inserts_every_complaint(con, rows, cmap):
    assert merge_day(con, silver.build_silver_rows(rows, cmap, T1)[0]) == 3
    assert con.execute("SELECT count(*), count(DISTINCT complaint_id) FROM silver").fetchone() == (3, 3)


def test_rerun_changes_nothing(con, rows, cmap):
    merge_day(con, silver.build_silver_rows(rows, cmap, T1)[0])
    before = snapshot(con)
    assert merge_day(con, silver.build_silver_rows(rows, cmap, T2)[0]) == 0  # later run, same data
    assert snapshot(con) == before  # ingested_at not bumped either


def test_changed_source_row_updates_in_place(con, rows, cmap):
    merge_day(con, silver.build_silver_rows(rows, cmap, T1)[0])
    rows[3]["CDESCR"] = "Edited by NHTSA"
    assert merge_day(con, silver.build_silver_rows(rows, cmap, T2)[0]) == 1
    assert con.execute("SELECT count(*) FROM silver").fetchone() == (3,)
    sql = "SELECT narrative, ingested_at FROM silver WHERE complaint_id = 9"
    narrative, ingested = con.execute(sql).fetchone()
    assert narrative == "Edited by NHTSA"
    assert ingested == T2


def test_create_table_sql_is_iceberg_partitioned_by_month():
    sql = silver.create_table_sql("glue_catalog.db.t", "s3://b/silver/t")
    assert sql.startswith("CREATE TABLE IF NOT EXISTS glue_catalog.db.t (complaint_id bigint,")
    assert "USING iceberg PARTITIONED BY (months(date_received))" in sql
    assert "LOCATION 's3://b/silver/t'" in sql
