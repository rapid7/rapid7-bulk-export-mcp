"""An organisation that loaded with no findings is named, not left to look missing."""

import time

import pytest

from src import mcp_server
from src.dashboard_report import render_report
from tests import test_multi_org_e2e
from tests.test_multi_org_e2e import ORGS, _load_one_org

platform = test_multi_org_e2e.platform

NOW = "2026-11-30T09:00:00+00:00"


@pytest.fixture
def report(tmp_path, monkeypatch):
    from src.duckdb_loader import VulnerabilityDatabase
    from tests.test_org_labels import _load as load_org

    database = VulnerabilityDatabase(str(tmp_path / "data.db"))
    load_org(database, tmp_path, "ORG-A", "japan")
    load_org(database, tmp_path, "ORG-B", "us")
    monkeypatch.setattr(mcp_server, "db", database)
    monkeypatch.setattr(mcp_server, "_DATA_DIR", tmp_path)
    monkeypatch.setattr(mcp_server, "load_org_labels", lambda: ["japan", "us", "europe"])
    seen = {}
    monkeypatch.setattr(mcp_server, "_write_private_file", lambda path, html: seen.update(html=html))
    monkeypatch.setattr(mcp_server, "_open_report", lambda path: True)

    def _run(rows):
        tracker = mcp_server._tracker()
        try:
            for label, row_count in rows.items():
                tracker.save_export(f"x-{label}", "COMPLETE", [], row_count=row_count, org_label=label)
        finally:
            tracker.close()
        summary = mcp_server.generate_rapid7_dashboard_report()
        assert summary.startswith("✓"), summary
        return seen["html"]

    yield _run
    database.close()


def _load(platform, empty, skip=()):
    for label in empty:
        platform.refresh(label, [])
    for label in ORGS:
        if label not in skip:
            _load_one_org(label, expected_rows=0 if label in empty else None)


def test_coverage_names_the_org_that_loaded_with_no_findings(platform):
    _load(platform, ["europe"])

    coverage = mcp_server.get_rapid7_org_coverage()

    assert "Loaded with no findings: europe.\n" in coverage


def test_coverage_is_unchanged_when_every_org_has_findings(platform):
    _load(platform, [])

    coverage = mcp_server.get_rapid7_org_coverage()

    assert coverage == (
        "Organizations present in the loaded vulnerability data: 3\n\n"
        "  ORG-JP: 3 findings across 3 assets\n"
        "  ORG-US: 2 findings across 2 assets\n"
        "  ORG-EU: 1 findings across 1 assets\n\n"
        "Configured organizations: 3\nLoaded today: 3\n\n"
        "Counts match. Portfolio totals cover every configured organization.\n"
        "\nRisk score available for 0 of 3 organisations.\n"
        "  - japan: not enabled for this organisation\n"
        "  - us: not enabled for this organisation\n"
        "  - europe: not enabled for this organisation\n"
    )


def test_coverage_names_every_org_that_loaded_with_no_findings(platform):
    _load(platform, ["europe", "us"])

    coverage = mcp_server.get_rapid7_org_coverage()

    assert "Loaded with no findings: europe, us.\n" in coverage


def test_coverage_does_not_name_an_org_that_was_not_loaded(platform):
    _load(platform, [], skip=["europe"])

    coverage = mcp_server.get_rapid7_org_coverage()

    assert "europe: not loaded today." in coverage
    assert "Loaded with no findings" not in coverage


def test_the_report_names_the_org_that_loaded_with_no_findings(report):
    html = report({"japan": 5, "us": 3, "europe": 0})

    assert "Loaded with no findings: europe." in html


def test_the_report_has_no_such_line_when_every_org_has_findings(report):
    assert "Loaded with no findings" not in report({"japan": 5, "us": 3, "europe": 2})


def test_the_report_does_not_name_an_org_that_was_not_loaded(report):
    assert "Loaded with no findings" not in report({"japan": 5, "us": 3})


def test_the_report_names_every_org_that_loaded_with_no_findings(report):
    html = report({"japan": 5, "us": 0, "europe": 0})

    assert "Loaded with no findings: europe." in html
    assert "The export for us was empty today, so its figures are from the earlier load on " in html


def test_the_renderer_leaves_its_output_unchanged_by_default():
    plain = render_report([], NOW, coverage_complete=True)

    assert plain == render_report([], NOW, coverage_complete=True, empty_orgs=())


def test_the_renderer_names_every_empty_org_and_escapes_them():
    html = render_report([], NOW, coverage_complete=True, empty_orgs=["a", "<b>"])

    assert "Loaded with no findings: a, &lt;b&gt;." in html
    assert "<b>." not in html


def test_loading_zero_rows_does_not_read_as_a_plain_success(platform):
    platform.refresh("europe", [])
    mcp_server.start_rapid7_export(export_type="vulnerability", org_label="europe")
    mcp_server.download_rapid7_export(export_id="export-europe", export_type="vulnerability")
    deadline = time.time() + 30
    text = ""
    while time.time() < deadline and "loaded successfully" not in text:
        text = mcp_server.check_rapid7_export_status(export_id="export-europe")
        time.sleep(0.2)

    assert "loaded successfully for org 'europe', but with 0 rows" in text
