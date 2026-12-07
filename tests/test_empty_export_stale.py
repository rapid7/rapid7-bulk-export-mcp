"""An org whose export is empty today keeps its earlier rows, and every output says they are from that load."""

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from src import mcp_server
from src.dashboard_queries import CARDS, run_card
from src.dashboard_report import render_report
from src.duckdb_loader import VulnerabilityDatabase
from src.risk_score_coverage import (
    EMPTY_EXPORT,
    LOADED_EMPTY,
    REASONS,
    build_risk_score_coverage,
    empty_export_lines,
)
from tests.test_org_labels import _assets
from tests.test_org_load_metadata import FRIDAY, MONDAY, _Clock, _org_file

NOW = "2026-09-25T10:00:00+00:00"
EARLIER = "2026-09-21 09:00 UTC"
STALE_LINE = f"The export for alpha was empty today, so its figures are from the earlier load on {EARLIER}."


@pytest.fixture
def clock(monkeypatch):
    from src import duckdb_loader

    monkeypatch.setattr(duckdb_loader, "datetime", _Clock)
    _Clock.current = MONDAY
    return _Clock


def _empty(directory, source):
    path = Path(directory) / f"empty-{Path(source).name}"
    pq.write_table(pq.read_table(source).slice(0, 0), path)
    return str(path)


def _load(db, directory, org_id, label, empty=False):
    files = {"asset_vulnerability": _org_file(directory, org_id, MONDAY), "asset": _assets(directory, org_id)}
    if empty:
        files = {prefix: _empty(directory, path) for prefix, path in files.items()}
    return db.load_parquet_files_by_prefix(
        {prefix: [path] for prefix, path in files.items()}, org_scoped=True, org_label=label
    )


@pytest.fixture
def stale_db(tmp_path, clock):
    database = VulnerabilityDatabase(str(tmp_path / "orgs.db"))
    _load(database, tmp_path, "ORG-A", "alpha")
    clock.current = FRIDAY
    _load(database, tmp_path, "ORG-B", "beta")
    assert _load(database, tmp_path, "ORG-A", "alpha", empty=True) == {"vulnerabilities": 0, "assets": 0}
    assert database.query("SELECT COUNT(*) AS n FROM vulnerabilities WHERE \"orgId\" = 'ORG-A'") == [{"n": 1}]
    yield database
    database.close()


def _html(db, empty_orgs, coverage_complete=True):
    return render_report([run_card(db, name) for name in CARDS], NOW, coverage_complete, empty_orgs=empty_orgs)


def test_the_report_does_not_call_an_org_with_earlier_rows_loaded_with_no_findings(stale_db):
    html = _html(stale_db, ["alpha"])

    assert "Loaded with no findings" not in html
    assert STALE_LINE in html


def test_the_report_says_which_combined_figures_are_from_an_earlier_load(stale_db):
    html = _html(stale_db, ["alpha"])

    assert "Organisation coverage check: complete.</div>" not in html
    assert f"some figures are from an earlier load: alpha (loaded {EARLIER})." in html
    assert f'<p class="scope">Includes figures from an earlier load: alpha (loaded {EARLIER}).</p>' in html


def test_an_empty_org_with_no_earlier_rows_keeps_the_no_findings_wording(stale_db):
    html = _html(stale_db, ["alpha", "gamma"])

    assert "Loaded with no findings: gamma." in html
    assert STALE_LINE in html


def test_the_report_tool_shows_the_stale_org(stale_db, tmp_path, monkeypatch):
    monkeypatch.setattr(mcp_server, "db", stale_db)
    monkeypatch.setattr(mcp_server, "_DATA_DIR", tmp_path)
    monkeypatch.setattr(mcp_server, "load_org_labels", lambda: ["alpha", "beta"])
    seen = {}
    monkeypatch.setattr(mcp_server, "_write_private_file", lambda path, html: seen.update(html=html))
    monkeypatch.setattr(mcp_server, "_open_report", lambda path: True)
    tracker = mcp_server._tracker()
    try:
        tracker.save_export("x-alpha", "COMPLETE", [], row_count=0, org_label="alpha")
        tracker.save_export("x-beta", "COMPLETE", [], row_count=1, org_label="beta")
    finally:
        tracker.close()

    summary = mcp_server.generate_rapid7_dashboard_report()

    assert summary.startswith("✓"), summary
    assert "Loaded with no findings" not in seen["html"]
    assert STALE_LINE in seen["html"]


def test_risk_score_coverage_marks_the_empty_export_and_keeps_the_no_findings_reason(stale_db):
    coverage = build_risk_score_coverage(
        ["alpha", "gamma"],
        ["alpha", "gamma"],
        stale_db.get_org_labels(),
        {},
        stale_db.get_org_load_metadata("vulnerabilities"),
        loaded_empty=["alpha", "gamma"],
    )

    assert [(entry.label, entry.status) for entry in coverage.entries] == [
        ("alpha", EMPTY_EXPORT),
        ("gamma", LOADED_EMPTY),
    ]
    assert "loaded with no findings" not in REASONS[EMPTY_EXPORT]


def test_the_coverage_lines_name_the_earlier_load(stale_db):
    lines = empty_export_lines(
        ["alpha", "gamma"], stale_db.get_org_labels(), stale_db.get_org_load_metadata("vulnerabilities")
    )

    assert lines == [
        "Loaded with no findings: gamma.",
        f"{STALE_LINE} Portfolio totals include those earlier figures.",
    ]


def test_the_coverage_lines_are_unchanged_without_earlier_rows():
    assert empty_export_lines(["beta", "gamma"], {}, {}) == ["Loaded with no findings: beta, gamma."]
    assert empty_export_lines([], {}, {}) == []
