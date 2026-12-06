from __future__ import annotations

import random
import ssl
import urllib.error
from datetime import date

import pytest

from conftest import DAY, make_row, write_zip
from ingest import nhtsa


@pytest.mark.parametrize(
    ("year", "start"), [(1995, 1995), (1999, 1995), (2024, 2020), (2025, 2025), (2029, 2025), (2030, 2030)]
)
def test_chunk_start_year(year, start):
    assert nhtsa.chunk_start_year(year) == start


def test_candidate_file_names_current_chunk():
    assert nhtsa.candidate_file_names(date(2026, 11, 17)) == [
        "COMPLAINTS_RECEIVED_2025-2029.zip",
        "COMPLAINTS_RECEIVED_2025-2028.zip",
        "COMPLAINTS_RECEIVED_2025-2027.zip",
        "COMPLAINTS_RECEIVED_2025-2026.zip",
    ]


def test_candidate_file_names_finished_chunk_first():
    assert nhtsa.candidate_file_names(date(2023, 5, 1))[0] == "COMPLAINTS_RECEIVED_2020-2024.zip"
    assert nhtsa.candidate_file_names(date(2023, 5, 1))[-1] == "COMPLAINTS_RECEIVED_2020-2023.zip"


def test_iter_rows_maps_all_51_fields(sample_zip):
    rows = list(nhtsa.iter_rows(sample_zip))
    assert len(rows) == 6
    assert set(rows[0]) == set(nhtsa.FIELDS)
    assert len(nhtsa.FIELDS) == 51


def test_iter_rows_counts_and_skips_malformed(tmp_path):
    path = write_zip(tmp_path / "x.zip", [make_row("1", "1", "20261117")], extra_lines=["too\tfew\tfields"])
    stats = nhtsa.ParseStats()
    rows = list(nhtsa.iter_rows(path, stats))
    assert len(rows) == 1
    assert (stats.rows_read, stats.rows_malformed) == (2, 1)


def test_rows_for_day_filters_date_and_product_and_drops_pii(sample_zip):
    rows = nhtsa.rows_for_day(nhtsa.iter_rows(sample_zip), DAY, ["V"], ["VEHICLE_OPERATOR", "DEALER_TEL"])
    assert {r["ODINO"] for r in rows} == {"11700010", "9", "11700002"}
    assert all(r["LDATE"] == "20261117" and r["PROD_TYPE"] == "V" for r in rows)
    assert all("VEHICLE_OPERATOR" not in r and "DEALER_TEL" not in r for r in rows)
    assert all(r["CDESCR"].endswith("[XXX]") for r in rows)  # redactions kept as-is


def test_cap_keeps_whole_complaints_in_numeric_order(sample_zip):
    rows = nhtsa.rows_for_day(nhtsa.iter_rows(sample_zip), DAY, ["V"], [])
    selected, available = nhtsa.cap_complaints(rows, 2)
    assert available == 3
    assert [r["ODINO"] for r in selected] == ["9", "11700002"]  # numeric, not string, order


def test_cap_keeps_all_component_rows_of_a_selected_complaint(sample_zip):
    rows = nhtsa.rows_for_day(nhtsa.iter_rows(sample_zip), DAY, ["V"], [])
    selected, _ = nhtsa.cap_complaints(rows, 3)
    assert [(r["ODINO"], r["CMPLID"]) for r in selected][-2:] == [("11700010", "3"), ("11700010", "4")]


def test_cap_is_independent_of_input_order(sample_zip):
    rows = nhtsa.rows_for_day(nhtsa.iter_rows(sample_zip), DAY, ["V"], [])
    shuffled = rows[:]
    random.Random(42).shuffle(shuffled)
    assert nhtsa.cap_complaints(rows, 2) == nhtsa.cap_complaints(shuffled, 2)


def test_cap_zero_selects_nothing(sample_zip):
    rows = nhtsa.rows_for_day(nhtsa.iter_rows(sample_zip), DAY, ["V"], [])
    assert nhtsa.cap_complaints(rows, 0) == ([], 3)


def test_retries_then_succeeds_on_5xx():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise urllib.error.HTTPError("u", 503, "busy", {}, None)
        return "ok"

    assert nhtsa._with_retries(flaky, attempts=4, base_delay=0, sleep=lambda _s: None) == "ok"
    assert calls["n"] == 3


def test_does_not_retry_404():
    calls = {"n": 0}

    def missing():
        calls["n"] += 1
        raise urllib.error.HTTPError("u", 404, "nope", {}, None)

    with pytest.raises(urllib.error.HTTPError):
        nhtsa._with_retries(missing, attempts=4, base_delay=0, sleep=lambda _s: None)
    assert calls["n"] == 1


def test_does_not_retry_certificate_errors():
    calls = {"n": 0}

    def bad_cert():
        calls["n"] += 1
        raise urllib.error.URLError(ssl.SSLCertVerificationError("unable to get local issuer certificate"))

    with pytest.raises(urllib.error.URLError):
        nhtsa._with_retries(bad_cert, attempts=4, base_delay=0, sleep=lambda _s: None)
    assert calls["n"] == 1
