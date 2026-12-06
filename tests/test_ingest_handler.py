from __future__ import annotations

import json
from dataclasses import replace
from datetime import date

import boto3
import pytest
from moto import mock_aws

from common.storage import LocalStorage, S3Storage
from conftest import DAY, make_row, write_zip
from ingest import bronze, handler

PREFIX = "bronze/complaints/date_received=2026-11-17/"


def test_resolve_day_applies_lag_to_run_date():
    assert handler.resolve_day({"run_date": "2026-11-24T06:00:00Z"}, lag_days=7) == date(2026, 11, 17)


def test_resolve_day_uses_exact_date_received():
    assert handler.resolve_day({"date_received": "2026-11-17"}, lag_days=7) == DAY


def test_resolve_day_requires_a_date():
    with pytest.raises(ValueError, match="run_date"):
        handler.resolve_day({}, lag_days=7)


def test_run_writes_data_and_manifest(tmp_path, settings, fetch_from):
    storage = LocalStorage(tmp_path / "lake")
    summary = handler.run(DAY, settings, storage, run_id="r1", fetch=fetch_from())

    assert summary["status"] == "ok"
    assert storage.list_keys(PREFIX) == [PREFIX + "_manifest.json", PREFIX + "part-000.jsonl.gz"]
    rows = bronze.decode_jsonl_gz(storage.get(PREFIX + "part-000.jsonl.gz"))
    assert [r["ODINO"] for r in rows] == ["9", "11700002", "11700010", "11700010"]
    assert all("VEHICLE_OPERATOR" not in r for r in rows)

    manifest = json.loads(storage.get(PREFIX + "_manifest.json"))
    assert manifest["complaints_available"] == 3
    assert manifest["complaints_selected"] == 3
    assert manifest["rows_written"] == 4
    assert manifest["source_rows_read"] == 6


def test_rerun_produces_identical_data_and_no_duplicates(tmp_path, settings, fetch_from):
    storage = LocalStorage(tmp_path / "lake")
    handler.run(DAY, settings, storage, run_id="r1", fetch=fetch_from())
    first = storage.get(PREFIX + "part-000.jsonl.gz")
    handler.run(DAY, settings, storage, run_id="r2", fetch=fetch_from())

    assert storage.get(PREFIX + "part-000.jsonl.gz") == first  # byte-identical
    assert len(storage.list_keys(PREFIX)) == 2


def test_rerun_replaces_stale_files(tmp_path, settings, fetch_from):
    storage = LocalStorage(tmp_path / "lake")
    storage.put(PREFIX + "part-999.jsonl.gz", b"stale from an older layout")
    handler.run(DAY, settings, storage, run_id="r1", fetch=fetch_from())
    assert PREFIX + "part-999.jsonl.gz" not in storage.list_keys(PREFIX)


def test_per_run_cap(tmp_path, settings, fetch_from):
    storage = LocalStorage(tmp_path / "lake")
    summary = handler.run(
        DAY, replace(settings, max_records_per_run=1), storage, run_id="r", fetch=fetch_from()
    )
    assert (summary["complaints_selected"], summary["complaints_available"]) == (1, 3)


def test_total_cap_limits_then_skips(tmp_path, settings, fetch_from):
    storage = LocalStorage(tmp_path / "lake")
    other_day = "bronze/complaints/date_received=2026-11-10/_manifest.json"
    storage.put(other_day, json.dumps({"complaints_selected": 4}).encode())

    limited = handler.run(
        DAY, replace(settings, max_total_records=6), storage, run_id="r", fetch=fetch_from()
    )
    assert limited["complaints_selected"] == 2  # only 2 left under the cap of 6

    storage.put(other_day, json.dumps({"complaints_selected": 6}).encode())
    skipped = handler.run(
        DAY, replace(settings, max_total_records=6), storage, run_id="r", fetch=fetch_from()
    )
    assert skipped["status"] == "skipped_total_cap"


def test_rerunning_a_day_does_not_count_against_its_own_cap(tmp_path, settings, fetch_from):
    storage = LocalStorage(tmp_path / "lake")
    capped = replace(settings, max_total_records=3)
    handler.run(DAY, capped, storage, run_id="r1", fetch=fetch_from())
    again = handler.run(DAY, capped, storage, run_id="r2", fetch=fetch_from())
    assert again["status"] == "ok"
    assert again["complaints_selected"] == 3


def test_empty_day_writes_empty_file_and_manifest(tmp_path, settings, fetch_from):
    zip_path = write_zip(tmp_path / "empty.zip", [make_row("1", "1", "20250101")])
    storage = LocalStorage(tmp_path / "lake")
    summary = handler.run(DAY, settings, storage, run_id="r", fetch=fetch_from(zip_path))
    assert summary["complaints_available"] == 0
    assert bronze.decode_jsonl_gz(storage.get(PREFIX + "part-000.jsonl.gz")) == []


@mock_aws
def test_run_against_s3(settings, fetch_from):
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="lake")
    storage = S3Storage("lake", client=client)

    handler.run(DAY, settings, storage, run_id="r1", fetch=fetch_from())
    handler.run(DAY, settings, storage, run_id="r2", fetch=fetch_from())

    keys = [o["Key"] for o in client.list_objects_v2(Bucket="lake")["Contents"]]
    assert sorted(keys) == [PREFIX + "_manifest.json", PREFIX + "part-000.jsonl.gz"]


def test_bronze_round_trip_keeps_unicode_line_separators():
    # Real NHTSA narratives contain U+2028; str.splitlines() would cut those records in half.
    rows = [{"ODINO": "1", "CDESCR": "first\u2028second\x85third"}, {"ODINO": "2", "CDESCR": "ok"}]
    assert bronze.decode_jsonl_gz(bronze.encode_jsonl_gz(rows)) == rows
