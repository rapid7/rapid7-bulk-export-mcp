"""Multi-org defect regressions. The tracker is real because the defects live in how the tools use it."""

import json
import os
import threading
import time

import pytest

from src import config, mcp_server, orchestrator
from src.export_tracker import ExportTracker
from src.graphql_client import RegionUnavailableError

KEY_PREFIX = "key-for-"


class FakeDB:
    def __init__(self):
        self.purged = False

    def purge(self):
        self.purged = True


def _status(state, files=True):
    url = "https://fake.invalid/file.parquet"
    if not files:
        return {"status": state, "parquetFiles": [], "result": []}
    return {"status": state, "parquetFiles": [url], "result": [{"prefix": "asset_vulnerability", "urls": [url]}]}


@pytest.fixture
def server(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    monkeypatch.setattr(mcp_server, "_DATA_DIR", data_dir)
    monkeypatch.setattr(mcp_server, "db", None)
    monkeypatch.setattr(config, "_get_key_from_keychain", lambda name: None)
    monkeypatch.delenv("RAPID7_ORGS_FILE", raising=False)
    monkeypatch.setenv("RAPID7_API_KEY", "single-org-placeholder-key")
    monkeypatch.setenv("RAPID7_REGION", "us")

    started = []
    lock = threading.Lock()

    def _record(ctx, export_id, export_type):
        with lock:
            started.append(export_id)

    monkeypatch.setattr(orchestrator, "run_download_and_load", _record)
    return started


def _write_orgs_file(path, labels):
    path.write_text(json.dumps({"orgs": [{"label": label, "key_ref": f"R7_KEY_{label.upper()}"} for label in labels]}))


@pytest.fixture
def orgs(server, tmp_path, monkeypatch):
    def _configure(labels):
        orgs_file = tmp_path / "orgs.json"
        _write_orgs_file(orgs_file, labels)
        monkeypatch.setenv("RAPID7_ORGS_FILE", str(orgs_file))
        for label in labels:
            monkeypatch.setenv(f"R7_KEY_{label.upper()}", f"{KEY_PREFIX}{label}")
        tracker = mcp_server._tracker()
        try:
            for label in labels:
                tracker.save_export(
                    export_id=f"export-{label}",
                    status="PENDING",
                    parquet_urls=[],
                    export_type="vulnerability",
                    org_label=label,
                )
        finally:
            tracker.close()
        return server

    return _configure


def _platform(monkeypatch, behaviour):
    def _get_status(cfg, export_id):
        label = export_id.removeprefix("export-")
        assert cfg["api_key"] == f"{KEY_PREFIX}{label}", "export polled with another org's key"
        outcome = behaviour[label]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(mcp_server, "get_export_status", _get_status)


def _row(export_id):
    tracker = mcp_server._tracker()
    try:
        return tracker.get_export_by_id(export_id)
    finally:
        tracker.close()


@pytest.mark.parametrize(
    ("outcome", "expected_counts", "reason"),
    [
        (
            _status("FAILED", files=False),
            "In progress: 0   Region unavailable: 0   Needs attention: 1",
            "the platform export failed",
        ),
        (
            _status("COMPLETE", files=False),
            "In progress: 0   Region unavailable: 0   Needs attention: 1",
            "no files",
        ),
        (
            RuntimeError("status service exploded"),
            "In progress: 0   Region unavailable: 0   Needs attention: 1",
            "status service exploded",
        ),
        (
            RegionUnavailableError("us.api.insight.rapid7.com answered HTTP 504"),
            "In progress: 0   Region unavailable: 1   Needs attention: 0",
            "region unavailable",
        ),
        (
            _status("PROCESSING", files=False),
            "In progress: 1   Region unavailable: 0   Needs attention: 0",
            None,
        ),
    ],
    ids=["platform-failed", "no-files", "status-error", "region-down", "still-processing"],
)
def test_check_multi_org_classifies_each_download_outcome(orgs, monkeypatch, outcome, expected_counts, reason):
    started = orgs(["alpha"])
    _platform(monkeypatch, {"alpha": outcome})

    result = mcp_server.check_rapid7_multi_org_export(wait_seconds=0)

    assert f"Loaded: 0   {expected_counts}" in result
    assert started == []
    if reason is None:
        assert "Still working." in result
    else:
        assert "Still working." not in result
        assert reason in result


def test_check_multi_org_final_message_names_each_org_needing_attention(orgs, monkeypatch):
    orgs(["alpha", "beta", "gamma"])
    _platform(
        monkeypatch,
        {
            "alpha": _status("FAILED", files=False),
            "beta": _status("COMPLETE", files=False),
            "gamma": _status("COMPLETE"),
        },
    )

    result = mcp_server.check_rapid7_multi_org_export(wait_seconds=0)

    summary = result.split("Needs attention: 2", 1)[1]
    assert "alpha: the platform export failed" in summary
    assert "beta: the platform export finished with no files" in summary
    assert "gamma" not in summary


def test_check_multi_org_records_a_status_call_outage(orgs, monkeypatch):
    orgs(["alpha"])
    _platform(monkeypatch, {"alpha": RegionUnavailableError("us.api.insight.rapid7.com answered HTTP 504")})

    mcp_server.check_rapid7_multi_org_export(wait_seconds=0)

    tracker = mcp_server._tracker()
    try:
        outage = tracker.get_unavailable_today("vulnerability")["alpha"]
    finally:
        tracker.close()
    assert (outage["region"], outage["reason"]) == ("us", "us.api.insight.rapid7.com answered HTTP 504")


def test_check_multi_org_returns_at_once_when_only_failures_remain(orgs, monkeypatch):
    orgs(["alpha"])
    _platform(monkeypatch, {"alpha": _status("FAILED", files=False)})
    monkeypatch.setattr(mcp_server, "_CHECK_POLL_INTERVAL_SECONDS", 0.05)

    began = time.monotonic()
    mcp_server.check_rapid7_multi_org_export(wait_seconds=3)

    assert time.monotonic() - began < 2.0, "the poll loop never settled"


def test_check_multi_org_polls_orgs_behind_ones_still_processing(orgs, monkeypatch):
    started = orgs(["a1", "a2", "a3", "b1", "b2"])
    _platform(
        monkeypatch,
        {
            "a1": _status("PROCESSING", files=False),
            "a2": _status("PROCESSING", files=False),
            "a3": _status("PROCESSING", files=False),
            "b1": _status("COMPLETE"),
            "b2": _status("COMPLETE"),
        },
    )

    result = mcp_server.check_rapid7_multi_org_export(wait_seconds=0)

    assert sorted(started) == ["export-b1", "export-b2"]
    assert "queued behind" not in result


@pytest.mark.parametrize(("org_count", "expected_started"), [(3, 3), (5, 3)])
def test_check_multi_org_still_caps_concurrent_loads(orgs, monkeypatch, org_count, expected_started):
    labels = [f"org{i}" for i in range(org_count)]
    started = orgs(labels)
    _platform(monkeypatch, {label: _status("COMPLETE") for label in labels})

    result = mcp_server.check_rapid7_multi_org_export(wait_seconds=0)

    assert len(started) == expected_started
    assert result.count("queued behind") == org_count - expected_started


def test_check_multi_org_starts_a_queued_org_once_a_slot_frees(orgs, monkeypatch):
    labels = ["org0", "org1", "org2", "org3"]
    started = orgs(labels)
    _platform(monkeypatch, {label: _status("COMPLETE") for label in labels})

    mcp_server.check_rapid7_multi_org_export(wait_seconds=0)
    tracker = mcp_server._tracker()
    try:
        tracker.set_phase(started[0], mcp_server.PHASE_COMPLETE, row_count=1)
    finally:
        tracker.close()
    mcp_server.check_rapid7_multi_org_export(wait_seconds=0)

    assert "export-org3" in started


@pytest.mark.parametrize("export_type", ["vulnerability", "remediation"])
def test_concurrent_downloads_of_one_export_start_one_load(server, monkeypatch, export_type):
    started = server
    monkeypatch.setattr(mcp_server, "get_export_status", lambda cfg, export_id: _status("COMPLETE"))
    # Two first-ever tracker opens race on creating the schema, which is not the race under test.
    mcp_server._tracker().close()
    real_get = ExportTracker.get_export_by_id

    def _slow_get(self, export_id):
        row = real_get(self, export_id)
        time.sleep(0.3)
        return row

    monkeypatch.setattr(ExportTracker, "get_export_by_id", _slow_get)

    results = []

    def _call():
        results.append(mcp_server.download_rapid7_export(export_id="exp-race", export_type=export_type))

    threads = [threading.Thread(target=_call) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert started == ["exp-race"]
    assert sum(1 for text in results if text.startswith("▶️")) == 1
    assert sum(1 for text in results if "already in progress" in text) == 1


def test_purge_removes_saved_reports_only(server, monkeypatch, tmp_path):
    monkeypatch.setattr(mcp_server, "db", FakeDB())
    reports = mcp_server._DATA_DIR / "reports"
    reports.mkdir()
    (reports / "multi-org-report-20261201T000000000000Z.html").write_text("a")
    (reports / "multi-org-report-20261202T000000000000Z.html").write_text("b")
    (reports / "notes.txt").write_text("keep")
    (reports / "multi-org-report-folder.html").mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_report = outside / "multi-org-report-elsewhere.html"
    outside_report.write_text("keep")
    os.symlink(outside_report, reports / "multi-org-report-link.html")
    sibling = mcp_server._DATA_DIR / "multi-org-report-sibling.html"
    sibling.write_text("keep")

    result = mcp_server.purge_rapid7_data()

    assert "2 saved HTML report(s)" in result
    assert sorted(path.name for path in reports.iterdir()) == [
        "multi-org-report-folder.html",
        "multi-org-report-link.html",
        "notes.txt",
    ]
    assert outside_report.read_text() == "keep"
    assert sibling.exists()


def test_purge_does_not_follow_a_symlinked_reports_folder(server, monkeypatch, tmp_path):
    monkeypatch.setattr(mcp_server, "db", FakeDB())
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    target = outside / "multi-org-report-20261201T000000000000Z.html"
    target.write_text("keep")
    os.symlink(outside, mcp_server._DATA_DIR / "reports")

    result = mcp_server.purge_rapid7_data()

    assert "0 saved HTML report(s)" in result
    assert target.exists()


def test_purge_with_no_reports_folder_reports_zero(server, monkeypatch):
    monkeypatch.setattr(mcp_server, "db", FakeDB())

    result = mcp_server.purge_rapid7_data()

    assert "purged" in result
    assert "0 saved HTML report(s)" in result


def test_check_export_status_error_redacts_the_key(server, monkeypatch):
    secret = "single-org-placeholder-key"

    def _boom(cfg, export_id):
        raise RuntimeError(f"request with key {secret} failed")

    monkeypatch.setattr(mcp_server, "get_export_status", _boom)

    result = mcp_server.check_rapid7_export_status(export_id="exp-1")

    assert result.startswith("✗ Error checking export status")
    assert secret not in result
    assert "***REDACTED***" in result


def _create_counter(monkeypatch):
    created = []

    def _create(cfg):
        created.append(cfg.get("label"))
        return f"new-{len(created)}"

    monkeypatch.setattr(mcp_server, "create_vulnerability_export", _create)
    monkeypatch.setattr(mcp_server, "create_policy_export", _create)
    return created


@pytest.mark.parametrize(
    ("orgs_listed", "export_type", "refused"),
    [
        (None, "vulnerability", False),
        ([], "vulnerability", False),
        (["alpha"], "vulnerability", True),
        (["alpha"], "policy", False),
    ],
    ids=["no-orgs-file", "empty-default-orgs-file", "orgs-file", "orgs-file-policy"],
)
def test_unlabelled_start_with_an_org_list(server, monkeypatch, tmp_path, orgs_listed, export_type, refused):
    if orgs_listed is not None:
        default = tmp_path / "default-orgs.json"
        _write_orgs_file(default, orgs_listed)
        monkeypatch.setattr(config, "default_orgs_file", lambda: default)
        monkeypatch.setenv("R7_KEY_ALPHA", f"{KEY_PREFIX}alpha")
    created = _create_counter(monkeypatch)

    result = mcp_server.start_rapid7_export(export_type=export_type)

    if refused:
        assert result.startswith("✗")
        assert "org_label" in result and "list_rapid7_orgs" in result
        assert created == []
    else:
        assert result.startswith("✓"), result
        assert created == [None]


@pytest.mark.parametrize(
    ("orgs_listed", "refused"),
    [(None, False), ([], False), (["alpha"], True)],
    ids=["no-orgs-file", "empty-default-orgs-file", "orgs-file"],
)
def test_unlabelled_download_with_an_org_list(server, monkeypatch, tmp_path, orgs_listed, refused):
    started = server
    if orgs_listed is not None:
        default = tmp_path / "default-orgs.json"
        _write_orgs_file(default, orgs_listed)
        monkeypatch.setattr(config, "default_orgs_file", lambda: default)
        monkeypatch.setenv("R7_KEY_ALPHA", f"{KEY_PREFIX}alpha")
    monkeypatch.setattr(mcp_server, "get_export_status", lambda cfg, export_id: _status("COMPLETE"))

    result = mcp_server.download_rapid7_export(export_id="exp-unlabelled", export_type="vulnerability")

    if refused:
        assert result.startswith("✗")
        assert "org_label" in result and "list_rapid7_orgs" in result
        assert started == []
        assert _row("exp-unlabelled") is None
    else:
        assert result.startswith("▶️"), result
        assert started == ["exp-unlabelled"]


@pytest.mark.parametrize(
    ("single_key", "orgs_file", "refused"),
    [
        (False, "named-one-org", False),
        (False, "default-one-org", False),
        (False, "default-empty", True),
        (False, "named-empty", True),
        (False, "named-missing", True),
        (True, "default-empty", False),
        (True, "named-missing", False),
    ],
)
def test_write_precondition_needs_a_listed_org(monkeypatch, tmp_path, single_key, orgs_file, refused):
    monkeypatch.setattr(mcp_server, "key_configured", lambda: single_key)
    monkeypatch.delenv("RAPID7_ORGS_FILE", raising=False)
    path = tmp_path / "orgs.json"
    where, contents = orgs_file.split("-", 1)
    if contents == "one-org":
        _write_orgs_file(path, ["alpha"])
    elif contents == "empty":
        _write_orgs_file(path, [])
    if where == "named":
        monkeypatch.setenv("RAPID7_ORGS_FILE", str(path))
    else:
        monkeypatch.setattr(config, "default_orgs_file", lambda: path)

    result = mcp_server._write_precondition()

    assert (result == mcp_server._NO_KEY_MESSAGE) is refused
