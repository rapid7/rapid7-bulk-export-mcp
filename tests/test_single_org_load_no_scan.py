"""A single-org snapshot load records no per-org load times, so it never scans the loaded tables for orgs."""

import pytest

from src import mcp_server
from src.dashboard_queries import CARDS, run_card
from src.dashboard_report import render_report
from src.duckdb_loader import ORG_LOAD_METADATA_TABLE, VulnerabilityDatabase
from src.risk_score_coverage import current_org_risk_scores
from tests.test_org_labels import _assets
from tests.test_org_load_metadata import FRIDAY, MONDAY, _Clock, _org_file


@pytest.fixture
def clock(monkeypatch):
    from src import duckdb_loader

    monkeypatch.setattr(duckdb_loader, "datetime", _Clock)
    _Clock.current = MONDAY
    return _Clock


@pytest.fixture
def db(tmp_path):
    database = VulnerabilityDatabase(str(tmp_path / "single.db"))
    yield database
    database.close()


def _snapshot(db, tmp_path, org_id="ORG-A", first_found=MONDAY):
    return db.load_parquet_files_by_prefix(
        {"asset_vulnerability": [_org_file(tmp_path, org_id, first_found)], "asset": [_assets(tmp_path, org_id)]}
    )


def _has_table(db, name):
    rows = db.query("SELECT COUNT(*) AS n FROM information_schema.tables WHERE table_name = $name", {"name": name})
    return rows[0]["n"] > 0


def test_a_snapshot_load_does_not_scan_the_table_for_orgs(db, tmp_path, monkeypatch):
    scanned = []
    record = classmethod(lambda cls, conn, table_name: scanned.append(table_name))
    monkeypatch.setattr(VulnerabilityDatabase, "_distinct_table_orgs", record)

    assert _snapshot(db, tmp_path) == {"vulnerabilities": 1, "assets": 1}
    assert scanned == []


def test_a_snapshot_load_creates_no_per_org_load_table(db, tmp_path, clock):
    _snapshot(db, tmp_path)
    clock.current = FRIDAY
    _snapshot(db, tmp_path, first_found=FRIDAY)

    assert not _has_table(db, ORG_LOAD_METADATA_TABLE)
    assert db.get_org_load_metadata("vulnerabilities") == {}
    assert db.get_load_metadata()["vulnerabilities"] == FRIDAY


def test_the_cards_and_scores_read_a_single_org_database_without_the_table(db, tmp_path, clock):
    _snapshot(db, tmp_path)

    cards = [run_card(db, name) for name in CARDS]

    assert {card["as_of"] for card in cards} == {MONDAY.isoformat() + "+00:00"}
    assert current_org_risk_scores(db) == {}
    assert "Organisation coverage check: complete." in render_report(cards, "2026-09-21T10:00:00+00:00", True)
    assert not _has_table(db, ORG_LOAD_METADATA_TABLE)


def test_the_data_age_note_reads_a_single_org_database_without_the_table(db, tmp_path, clock, monkeypatch):
    _snapshot(db, tmp_path)
    monkeypatch.setattr(mcp_server, "db", db)
    monkeypatch.setattr(mcp_server, "storage_configured", lambda: True)

    assert mcp_server._freshness_note().startswith("\n\nData last loaded ")
    assert not _has_table(db, ORG_LOAD_METADATA_TABLE)
