"""Shared fixtures: build small NHTSA-format zip files so tests never hit the network or AWS."""

from __future__ import annotations

import zipfile
from datetime import date
from pathlib import Path

import pytest

from common.config import IngestSettings
from ingest import nhtsa


def make_row(odino: str, cmplid: str, ldate: str, compdesc: str = "ENGINE", prod_type: str = "V",
             **overrides: str) -> list[str]:  # fmt: skip
    values = dict.fromkeys(nhtsa.FIELDS, "")
    values.update(
        CMPLID=cmplid, ODINO=odino, MAKETXT="FORD", MODELTXT="EXPLORER", YEARTXT="2016", CRASH="N",
        FIRE="N", INJURED="0", DEATHS="0", COMPDESC=compdesc, STATE="MA", VIN="1FM5K7D8XGG",
        DATEA=ldate, LDATE=ldate, CDESCR=f"Narrative for {odino} [XXX]", PROD_TYPE=prod_type,
        VEHICLE_OPERATOR="Jane Doe", DEALER_TEL="555-0100",
    )  # fmt: skip
    values.update(overrides)
    return [values[f] for f in nhtsa.FIELDS]


def write_zip(path: Path, rows: list[list[str]], extra_lines: list[str] | None = None) -> Path:
    lines = ["\t".join(r) for r in rows] + (extra_lines or [])
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("COMPLAINTS_RECEIVED_2025-2026.txt", "\n".join(lines) + "\n")
    return path


DAY = date(2026, 11, 17)


@pytest.fixture
def sample_rows() -> list[list[str]]:
    d, other = "20261117", "20261116"
    return [
        make_row("11700010", "3", d, "ENGINE:COOLING SYSTEM"),
        make_row("11700010", "4", d, "ELECTRICAL SYSTEM"),  # same complaint, 2nd component
        make_row("9", "1", d, "AIR BAGS"),  # numeric sort: 9 < 11700010
        make_row("11700002", "2", d, "STEERING"),
        make_row("11700003", "5", d, "TIRES", prod_type="T"),  # not a vehicle -> excluded
        make_row("11699999", "6", other, "ENGINE"),  # other day -> excluded
    ]


@pytest.fixture
def sample_zip(tmp_path: Path, sample_rows) -> Path:
    return write_zip(tmp_path / "COMPLAINTS_RECEIVED_2025-2026.zip", sample_rows)


@pytest.fixture
def settings() -> IngestSettings:
    return IngestSettings(
        source_base_url="https://example.test/cmpl",
        product_types=("V",),
        drop_fields=("VEHICLE_OPERATOR", "DEALER_TEL"),
        lag_days=7,
        max_records_per_run=500,
        max_total_records=5000,
        bronze_prefix="bronze/complaints/",
    )


@pytest.fixture
def fetch_from(sample_zip):
    """A fetcher that returns a local zip instead of downloading."""

    def make(zip_path: Path = sample_zip):
        def fetch(_day, _base, _workdir):
            return nhtsa.DownloadedFile(url="https://example.test/x.zip", path=zip_path, last_modified="x")

        return fetch

    return make
