"""Risk score coverage lines in the org coverage tool and the report summary."""

import re
from datetime import datetime, timedelta

import pytest

from src import mcp_server
from src import risk_score as rs
from src.db_utils import duckdb_connection
from src.duckdb_loader import ORG_RISK_SCORE_TABLE, OrgRiskScoreRow, VulnerabilityDatabase
from src.risk_score_coverage import (
    EMPTY_EXPORT,
    LOADED_EMPTY,
    NOT_FETCHED,
    NOT_RECORDED,
    PENDING,
    STALE,
    build_risk_score_coverage,
    current_org_risk_scores,
    risk_score_lines,
)
from tests.test_dashboard_queries import VULNS
from tests.test_dashboard_queries import _load as load_dashboard
from tests.test_org_labels import _load as load_org

FAKE_KEY = "fake-key-not-real-0000"
AT = datetime(2026, 12, 1, 9, 0)
STALE_REASON = "the stored score is older than the loaded data, reload this organisation's data to fetch it again"
EMPTY_REASON = "loaded with no findings, so no score was fetched"
EARLIER_REASON = "the export was empty today, so no score was fetched and its figures are from the earlier load"
MIXED_SENTENCE = "Do not compare scores across organisations until every organisation has one."

REASONS = [
    (rs.NO_SCORE, "no score available from the platform"),
    (rs.NOT_ENABLED, "not enabled for this organisation"),
    (rs.NOT_PERMITTED, "refused: check the key and the region"),
    (rs.UNAVAILABLE, "service unavailable, try again later"),
    (rs.NOT_SUPPORTED, "this region's service does not offer it yet"),
    (rs.INVALID, "the service sent a value that could not be used"),
]

# Captured from get_rapid7_org_coverage and generate_rapid7_dashboard_report before this change,
# with one org loaded and no org list (the report path and file name are normalised).
SINGLE_ORG_COVERAGE = (
    "Organizations present in the loaded vulnerability data: 1\n\n  ORG-A: 5 findings across 2 assets\n"
)
SINGLE_ORG_SUMMARY = (
    "✓ Report written to <PATH>\n"
    "Open it: [<NAME>](<URI>)\n"
    "Coverage: complete.\n"
    "Cards: Portfolio summary, Organisation risk distribution, New critical and high vulnerabilities, "
    "Remediated critical and high vulnerabilities, Unresolved findings by days active and severity, "
    "Organisation comparison."
)


def _row(org_id, status, score=None):
    return OrgRiskScoreRow(org_id, score, status, AT)


def _entries(coverage):
    return [(entry.label, entry.status, entry.reason) for entry in coverage.entries]


def _build(configured, loaded_today, labels, rows, loaded_at=None, loaded_empty=()):
    if loaded_at is None:
        loaded_at = {org_id: AT - timedelta(minutes=1) for org_id in set(labels) | set(rows)}
    return build_risk_score_coverage(configured, loaded_today, labels, rows, loaded_at, loaded_empty=loaded_empty)


@pytest.mark.parametrize(
    ("labels", "rows", "loaded_at", "expected"),
    [
        ({"ORG-A": "a"}, {}, None, (EMPTY_EXPORT, EARLIER_REASON)),
        ({}, {}, None, (LOADED_EMPTY, EMPTY_REASON)),
        ({"ORG-A": "a"}, {"ORG-A": _row("ORG-A", rs.OK, 432)}, None, (rs.OK, None)),
        (
            {"ORG-A": "a"},
            {"ORG-A": _row("ORG-A", rs.OK, 432)},
            {"ORG-A": AT + timedelta(hours=1)},
            (EMPTY_EXPORT, EARLIER_REASON),
        ),
    ],
    ids=["older-label-no-row", "first-ever-empty-load", "current-row-from-earlier-load", "stale-row"],
)
def test_an_org_loaded_empty_without_a_current_row_says_so(labels, rows, loaded_at, expected):
    coverage = _build(["a"], ["a"], labels, rows, loaded_at, loaded_empty=["a"])

    assert _entries(coverage) == [("a", *expected)]


@pytest.mark.parametrize("score", [True, 12.0, -1, 1001], ids=["bool", "float", "below-range", "above-range"])
def test_a_stored_ok_row_with_a_bad_score_reads_invalid(score):
    coverage = _build(["a"], ["a"], {"ORG-A": "a"}, {"ORG-A": _row("ORG-A", rs.OK, score)})

    assert _entries(coverage) == [("a", rs.INVALID, "the service sent a value that could not be used")]
    assert coverage.scored == 0


@pytest.mark.parametrize("stored", ["stale", "pending", "bogus"])
def test_a_status_that_cannot_be_stored_reads_invalid(stored):
    coverage = _build(["a"], ["a"], {"ORG-A": "a"}, {"ORG-A": _row("ORG-A", stored)})

    assert _entries(coverage) == [("a", rs.INVALID, "the service sent a value that could not be used")]


@pytest.mark.parametrize(
    ("loaded_at", "expected"),
    [
        ({"ORG-A": AT + timedelta(microseconds=1)}, (STALE, STALE_REASON)),
        ({"ORG-A": AT}, (rs.OK, None)),
        ({"ORG-A": AT - timedelta(seconds=1)}, (rs.OK, None)),
        ({}, (STALE, STALE_REASON)),
    ],
    ids=["fetched-before-load-is-stale", "same-instant-is-current", "after-load-is-current", "no-load-time-is-stale"],
)
def test_a_score_is_current_only_when_fetched_at_or_after_the_load(loaded_at, expected):
    rows = {"ORG-A": _row("ORG-A", rs.OK, 432)}

    coverage = _build(["a"], ["a"], {"ORG-A": "a"}, rows, loaded_at)
    lines = risk_score_lines(coverage)

    assert _entries(coverage) == [("a", *expected)]
    assert coverage.scored == (1 if expected[0] == rs.OK else 0)
    assert ("432" in "\n".join(lines)) is (expected[0] == rs.OK)


def test_an_old_score_of_an_org_not_loaded_today_is_still_not_fetched():
    rows = {"ORG-A": _row("ORG-A", rs.OK, 432)}

    coverage = _build(["a"], [], {"ORG-A": "a"}, rows, {"ORG-A": AT + timedelta(days=1)})

    assert _entries(coverage) == [("a", NOT_FETCHED, "no data loaded today, so no score was fetched")]


@pytest.mark.parametrize(
    ("loaded_today", "labels", "rows", "expected"),
    [
        (["a"], {}, {}, NOT_RECORDED),
        (["a"], {"ORG-A1": "a", "ORG-A2": "a"}, {"ORG-A1": _row("ORG-A1", rs.OK, 5)}, NOT_RECORDED),
        (["a"], {"ORG-A": "a"}, {}, PENDING),
        ([], {"ORG-A": "a"}, {}, NOT_FETCHED),
    ],
    ids=["loaded-no-org-id", "loaded-several-org-ids", "loaded-one-org-id-no-row", "not-loaded"],
)
def test_not_recorded_pending_and_not_fetched_are_told_apart(loaded_today, labels, rows, expected):
    coverage = _build(["a"], loaded_today, labels, rows)

    assert [entry.status for entry in coverage.entries] == [expected]
    if expected == NOT_RECORDED:
        assert coverage.entries[0].reason == "no score recorded for this label, see the server log"


def test_current_org_risk_scores_keeps_only_rows_fetched_since_the_load(tmp_path):
    database = VulnerabilityDatabase(str(tmp_path / "current.db"))
    try:
        load_org(database, tmp_path, "ORG-NEW", "new")
        load_org(database, tmp_path, "ORG-OLD", "old")
        loaded = database.get_org_load_metadata("vulnerabilities")
        database.record_org_risk_score("ORG-NEW", rs.RiskScoreResult(rs.OK, 10), loaded["ORG-NEW"])
        database.record_org_risk_score(
            "ORG-OLD", rs.RiskScoreResult(rs.OK, 20), loaded["ORG-OLD"] - timedelta(seconds=1)
        )
        database.record_org_risk_score("ORG-NO-LOAD", rs.RiskScoreResult(rs.NO_SCORE, None))

        current = current_org_risk_scores(database)
    finally:
        database.close()

    assert {org_id: (row.status, row.risk_score) for org_id, row in current.items()} == {"ORG-NEW": (rs.OK, 10)}


@pytest.mark.parametrize(("status", "reason"), REASONS)
def test_each_stored_status_gets_its_reason(status, reason):
    coverage = _build(["a"], ["a"], {"ORG-A": "a"}, {"ORG-A": _row("ORG-A", status)})

    assert _entries(coverage) == [("a", status, reason)]
    assert (coverage.scored, coverage.total) == (0, 1)
    assert risk_score_lines(coverage) == ["Risk score available for 0 of 1 organisations.", f"  - a: {reason}"]


@pytest.mark.parametrize(
    ("loaded_today", "labels", "expected"),
    [
        (["a"], {"ORG-A": "a"}, (PENDING, "not fetched yet, check again in a moment")),
        ([], {"ORG-A": "a"}, (NOT_FETCHED, "no data loaded today, so no score was fetched")),
        ([], {}, (NOT_FETCHED, "no data loaded today, so no score was fetched")),
    ],
    ids=["loaded-no-row-is-pending", "not-loaded-is-not-fetched", "no-label-no-data-is-not-fetched"],
)
def test_pending_needs_data_loaded_today(loaded_today, labels, expected):
    coverage = _build(["a"], loaded_today, labels, {})

    assert _entries(coverage) == [("a", *expected)]


@pytest.mark.parametrize(
    ("status", "score", "expected"),
    [(rs.OK, 432, (rs.OK, None)), (rs.NOT_ENABLED, None, (rs.NOT_ENABLED, "not enabled for this organisation"))],
    ids=["ok", "stored-failure"],
)
def test_a_current_row_from_a_load_on_an_earlier_day_keeps_its_status(status, score, expected):
    """Load on Monday, report on Tuesday: the row is still current, so it is not "not fetched"."""
    coverage = _build(["a"], [], {"ORG-A": "a"}, {"ORG-A": _row("ORG-A", status, score)})

    assert _entries(coverage) == [("a", *expected)]
    assert coverage.scored == (1 if status == rs.OK else 0)
    assert risk_score_lines(coverage)[0] == f"Risk score available for {coverage.scored} of 1 organisations."


def test_a_current_row_wins_over_an_empty_load():
    coverage = _build(["a"], ["a"], {"ORG-A": "a"}, {"ORG-A": _row("ORG-A", rs.OK, 432)}, loaded_empty=["a"])

    assert _entries(coverage) == [("a", rs.OK, None)]


def test_orphan_rows_are_ignored_and_each_configured_org_gets_one_entry():
    rows = {
        "ORG-A": _row("ORG-A", rs.OK, 432),
        "ORG-GONE": _row("ORG-GONE", rs.OK, 900),
        "ORG-OLD-B": _row("ORG-OLD-B", rs.OK, 100),
    }
    labels = {"ORG-A": "a", "ORG-B": "b"}

    coverage = _build(["a", "b", "c"], ["a", "b"], labels, rows)

    assert [entry.label for entry in coverage.entries] == ["a", "b", "c"]
    assert [entry.status for entry in coverage.entries] == [rs.OK, PENDING, NOT_FETCHED]
    assert (coverage.scored, coverage.total) == (1, 3)


def test_scores_print_as_whole_numbers():
    coverage = _build(["a"], ["a"], {"ORG-A": "a"}, {"ORG-A": _row("ORG-A", rs.OK, 7)})

    assert risk_score_lines(coverage) == ["Risk score available for 1 of 1 organisations.", "  - a: score 7"]


@pytest.mark.parametrize(
    ("statuses", "mixed"),
    [
        ({"a": rs.OK, "b": rs.OK}, False),
        ({"a": rs.UNAVAILABLE, "b": rs.NO_SCORE}, False),
        ({"a": rs.OK, "b": rs.NO_SCORE}, True),
    ],
    ids=["all-scored", "none-scored", "mixed"],
)
def test_the_comparison_warning_appears_only_when_some_but_not_all_have_a_score(statuses, mixed):
    labels = {f"ORG-{label}": label for label in statuses}
    rows = {
        f"ORG-{label}": _row(f"ORG-{label}", status, 500 if status == rs.OK else None)
        for label, status in statuses.items()
    }

    lines = risk_score_lines(_build(list(statuses), list(statuses), labels, rows))

    assert (MIXED_SENTENCE in lines) is mixed


class _Tracker:
    def __init__(self, loaded_today):
        self._loaded_today = set(loaded_today)

    def get_today_export(self, export_type, org_label):
        return {"export_id": "x"} if org_label in self._loaded_today else None

    def get_unavailable_today(self, export_type):
        return {}

    def close(self):
        pass


@pytest.fixture
def served(tmp_path, monkeypatch):
    database = VulnerabilityDatabase(str(tmp_path / "data.db"))
    load_org(database, tmp_path, "ORG-JP", "japan")
    load_org(database, tmp_path, "ORG-US", "us")
    load_org(database, tmp_path, "ORG-EU", "europe")
    monkeypatch.setattr(mcp_server, "db", database)
    monkeypatch.setattr(mcp_server, "_AWAITING_FIRST_REFRESH", False)
    monkeypatch.setattr(mcp_server, "_DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(mcp_server, "load_org_labels", lambda: ["japan", "us", "europe"])
    monkeypatch.setattr(mcp_server, "_tracker", lambda: _Tracker({"japan", "us", "europe"}))
    monkeypatch.setenv(mcp_server.REPORT_AUTO_OPEN_ENV, "false")
    monkeypatch.setenv("RAPID7_API_KEY", FAKE_KEY)
    yield database
    database.close()


MIXED_SECTION = (
    "\nRisk score available for 1 of 3 organisations.\n"
    "  - japan: score 432\n"
    "  - us: not enabled for this organisation\n"
    "  - europe: not fetched yet, check again in a moment\n"
    f"{MIXED_SENTENCE}\n"
)


def _score_mixed(database):
    database.record_org_risk_score("ORG-JP", rs.RiskScoreResult(rs.OK, 432))
    database.record_org_risk_score("ORG-US", rs.RiskScoreResult(rs.NOT_ENABLED, None))
    database.record_org_risk_score("ORG-GONE", rs.RiskScoreResult(rs.OK, 999))


def test_coverage_appends_the_risk_score_section_after_its_existing_lines(served):
    """The old lines compare as a set: orgs with equal finding counts have no fixed order between calls."""
    before = mcp_server.get_rapid7_org_coverage()
    _score_mixed(served)

    after = mcp_server.get_rapid7_org_coverage()

    existing = before.split("\nRisk score available")[0]
    assert existing.endswith("Counts match. Portfolio totals cover every configured organization.\n")
    head, marker, section = after.partition("\nRisk score available")
    assert sorted(head.splitlines()) == sorted(existing.splitlines())
    assert marker + section == MIXED_SECTION
    assert "999" not in after
    assert FAKE_KEY not in after


def test_a_database_without_the_score_table_reports_none_of_m(served):
    with duckdb_connection(served.db_path) as conn:
        exists = conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [ORG_RISK_SCORE_TABLE]
        ).fetchone()[0]
    assert exists == 0

    coverage = mcp_server.get_rapid7_org_coverage()

    assert coverage.endswith(
        "\nRisk score available for 0 of 3 organisations.\n"
        "  - japan: not fetched yet, check again in a moment\n"
        "  - us: not fetched yet, check again in a moment\n"
        "  - europe: not fetched yet, check again in a moment\n"
    )
    assert MIXED_SENTENCE not in coverage


@pytest.mark.parametrize(
    ("drop_europe_rows", "marker"),
    [(True, "Partial coverage: 2 of 3 organizations."), (False, "Do not present these as portfolio totals yet.")],
    ids=["partial", "stale-rows-warning"],
)
def test_every_coverage_outcome_still_gets_the_section(served, monkeypatch, drop_europe_rows, marker):
    monkeypatch.setattr(mcp_server, "_tracker", lambda: _Tracker({"japan", "us"}))
    if drop_europe_rows:
        with duckdb_connection(served.db_path) as conn:
            conn.execute("DELETE FROM vulnerabilities WHERE \"orgId\" = 'ORG-EU'")
    _score_mixed(served)

    coverage = mcp_server.get_rapid7_org_coverage()

    assert marker in coverage
    assert coverage.endswith(f"  - europe: no data loaded today, so no score was fetched\n{MIXED_SENTENCE}\n")


def test_the_report_summary_appends_the_same_section(served):
    _score_mixed(served)

    summary = mcp_server.generate_rapid7_dashboard_report()

    head, section = summary.split("\nRisk score available", 1)
    assert head.startswith("✓ Report written to ")
    assert "\nCards: " in head
    assert "\nRisk score available" + section + "\n" == MIXED_SECTION
    assert FAKE_KEY not in summary


def _normalised(summary):
    return re.sub(r"Open it: \[[^\]]+\]\([^)]+\)", "Open it: [<NAME>](<URI>)", summary).replace(
        summary.split("\n", 1)[0], "✓ Report written to <PATH>"
    )


@pytest.fixture
def single_org(tmp_path, monkeypatch):
    database = load_dashboard(tmp_path, rows=[v for v in VULNS if v[0] == "ORG-A"])
    # A stored score and label must not leak into single-org output.
    database.record_org_risk_score("ORG-A", rs.RiskScoreResult(rs.OK, 432))
    monkeypatch.setattr(mcp_server, "db", database)
    monkeypatch.setattr(mcp_server, "_AWAITING_FIRST_REFRESH", False)
    monkeypatch.setattr(mcp_server, "_DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(mcp_server, "load_org_labels", lambda: [])
    monkeypatch.setenv(mcp_server.REPORT_AUTO_OPEN_ENV, "false")
    (tmp_path / "data").mkdir()
    yield database
    database.close()


def test_single_org_coverage_is_byte_for_byte_unchanged(single_org):
    assert mcp_server.get_rapid7_org_coverage() == SINGLE_ORG_COVERAGE


def test_single_org_report_summary_is_byte_for_byte_unchanged(single_org):
    assert _normalised(mcp_server.generate_rapid7_dashboard_report()) == SINGLE_ORG_SUMMARY


def test_an_unreadable_score_table_says_so_and_keeps_the_coverage(served, monkeypatch):
    def _broken():
        raise RuntimeError(f"boom {FAKE_KEY}")

    monkeypatch.setattr(served, "get_org_risk_scores", _broken)

    coverage = mcp_server.get_rapid7_org_coverage()

    assert coverage.endswith(
        "Counts match. Portfolio totals cover every configured organization.\n"
        "\nRisk score coverage could not be read.\n"
    )
    assert FAKE_KEY not in coverage


def test_a_stale_row_is_reported_and_its_score_never_printed(served):
    served.record_org_risk_score("ORG-JP", rs.RiskScoreResult(rs.OK, 432), datetime(2020, 1, 1))

    coverage = mcp_server.get_rapid7_org_coverage()

    assert f"  - japan: {STALE_REASON}\n" in coverage
    assert "Risk score available for 0 of 3 organisations." in coverage
    assert "432" not in coverage


def test_a_failed_score_read_logs_only_the_exception_type(served, monkeypatch, caplog):
    def _broken():
        raise RuntimeError(f"boom {FAKE_KEY}")

    monkeypatch.setattr(served, "get_org_risk_scores", _broken)

    with caplog.at_level("DEBUG"):
        mcp_server.get_rapid7_org_coverage()

    assert all(FAKE_KEY not in record.getMessage() and not record.exc_info for record in caplog.records)
    assert any("RuntimeError" in record.getMessage() for record in caplog.records)


def test_the_report_summary_says_when_the_scores_cannot_be_read(served, monkeypatch):
    def _broken():
        raise RuntimeError(f"boom {FAKE_KEY}")

    monkeypatch.setattr(served, "get_org_risk_scores", _broken)

    summary = mcp_server.generate_rapid7_dashboard_report()

    assert summary.startswith("✓"), summary
    assert summary.endswith("\nRisk score coverage could not be read.")
    assert FAKE_KEY not in summary


def test_the_coverage_tool_reports_an_org_that_loaded_empty(served, monkeypatch):
    class _EmptyEurope(_Tracker):
        def get_today_export(self, export_type, org_label):
            export = super().get_today_export(export_type, org_label)
            return export and {**export, "row_count": 0 if org_label == "europe" else 1}

    monkeypatch.setattr(mcp_server, "_tracker", lambda: _EmptyEurope({"japan", "us", "europe"}))

    coverage = mcp_server.get_rapid7_org_coverage()

    assert f"  - europe: {EARLIER_REASON}\n" in coverage
