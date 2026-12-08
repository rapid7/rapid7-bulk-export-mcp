"""Orgs whose Parquet files differ in columns or column order load side by side with correct values."""

import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from src.duckdb_loader import VulnerabilityDatabase


def _write(directory, name, columns):
    path = Path(directory) / f"{name}.parquet"
    pq.write_table(pa.table(columns), path)
    return str(path)


def _rows(db):
    return {row["orgId"]: row for row in db.query("SELECT * FROM vulnerabilities")}


def test_an_org_with_extra_columns_loads_after_one_without_them():
    with tempfile.TemporaryDirectory() as tmpdir:
        db = VulnerabilityDatabase(str(Path(tmpdir) / "extra.db"))
        plain = _write(tmpdir, "a", {"orgId": ["ORG-A"], "vulnId": ["V1"], "severity": ["High"]})
        richer = _write(
            tmpdir,
            "b",
            {"orgId": ["ORG-B"], "vulnId": ["V2"], "severity": ["Low"], "bestSolutionType": ["patch"]},
        )

        db.load_parquet_files_by_prefix({"asset_vulnerability": [plain]})
        counts = db.load_parquet_files_by_prefix({"asset_vulnerability": [richer]}, org_scoped=True)

        rows = _rows(db)
        assert counts["vulnerabilities"] == 1
        assert rows["ORG-A"]["bestSolutionType"] is None
        assert rows["ORG-B"]["bestSolutionType"] == "patch"
        assert rows["ORG-A"]["vulnId"] == "V1" and rows["ORG-B"]["vulnId"] == "V2"
        db.close()


def test_an_org_missing_columns_loads_after_one_that_has_them():
    with tempfile.TemporaryDirectory() as tmpdir:
        db = VulnerabilityDatabase(str(Path(tmpdir) / "missing.db"))
        richer = _write(
            tmpdir,
            "a",
            {"orgId": ["ORG-A"], "vulnId": ["V1"], "severity": ["High"], "bestSolutionType": ["patch"]},
        )
        plain = _write(tmpdir, "b", {"orgId": ["ORG-B"], "vulnId": ["V2"], "severity": ["Low"]})

        db.load_parquet_files_by_prefix({"asset_vulnerability": [richer]})
        db.load_parquet_files_by_prefix({"asset_vulnerability": [plain]}, org_scoped=True)

        rows = _rows(db)
        assert rows["ORG-A"]["bestSolutionType"] == "patch"
        assert rows["ORG-B"]["bestSolutionType"] is None
        assert rows["ORG-B"]["severity"] == "Low"
        db.close()


def test_columns_in_a_different_order_land_under_the_right_names():
    with tempfile.TemporaryDirectory() as tmpdir:
        db = VulnerabilityDatabase(str(Path(tmpdir) / "order.db"))
        first = _write(tmpdir, "a", {"orgId": ["ORG-A"], "vulnId": ["V1"], "severity": ["High"]})
        reordered = _write(tmpdir, "b", {"severity": ["Low"], "vulnId": ["V2"], "orgId": ["ORG-B"]})

        db.load_parquet_files_by_prefix({"asset_vulnerability": [first]})
        db.load_parquet_files_by_prefix({"asset_vulnerability": [reordered]}, org_scoped=True)

        rows = _rows(db)
        assert rows["ORG-B"]["severity"] == "Low"
        assert rows["ORG-B"]["vulnId"] == "V2"
        db.close()


def test_an_extra_column_does_not_disturb_a_reload_of_the_org_that_already_has_it():
    with tempfile.TemporaryDirectory() as tmpdir:
        db = VulnerabilityDatabase(str(Path(tmpdir) / "reload.db"))
        plain = _write(tmpdir, "a", {"orgId": ["ORG-A"], "vulnId": ["V1"], "severity": ["High"]})
        richer = _write(
            tmpdir,
            "b",
            {"orgId": ["ORG-B"], "vulnId": ["V2"], "severity": ["Low"], "bestSolutionType": ["patch"]},
        )
        refreshed_a = _write(tmpdir, "a2", {"orgId": ["ORG-A"], "vulnId": ["V9"], "severity": ["High"]})

        db.load_parquet_files_by_prefix({"asset_vulnerability": [plain]})
        db.load_parquet_files_by_prefix({"asset_vulnerability": [richer]}, org_scoped=True)
        db.load_parquet_files_by_prefix({"asset_vulnerability": [refreshed_a]}, org_scoped=True)

        rows = _rows(db)
        assert rows["ORG-A"]["vulnId"] == "V9"
        assert rows["ORG-B"]["bestSolutionType"] == "patch"
        db.close()
