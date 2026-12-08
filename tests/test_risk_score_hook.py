"""After an org-scoped vulnerability load, each org's risk score is fetched with its own key and stored."""

import logging
import threading
from datetime import datetime

import pytest

from src import mcp_server, orchestrator, risk_score
from src.duckdb_loader import OrgRiskScoreRow, VulnerabilityDatabase
from src.risk_score import RiskScoreResult
from tests import test_orchestrator as base
from tests.test_orchestrator import FakeDB, OrgFakeDB, _context
from tests.test_org_labels import _load as _real_load

_track = base.TestRunDownloadAndLoadForAnOrg._track
_row = base.TestRunDownloadAndLoadForAnOrg._row

FAKE_KEYS = {"japan": "test-key-japan-0001", "us": "test-key-us-0002"}
FAKE_ORG_IDS = {"japan": "ORG-JP", "us": "ORG-US"}


def _config(label):
    return {"api_key": FAKE_KEYS[label], "endpoint": f"https://{label}.example.test", "label": label}


class ScoreFakeDB(OrgFakeDB):
    def __init__(self, row_counts=None):
        super().__init__(row_counts)
        self.labels = {}
        self.ids_for = {}
        self.scores = []
        self.lock = None
        self.recorded_under_lock = []

    def load_parquet_files_by_prefix(self, prefix_file_map, **kwargs):
        counts = super().load_parquet_files_by_prefix(prefix_file_map, **kwargs)
        label = kwargs.get("org_label")
        if label and sum(counts.values()):
            self.labels = {k: v for k, v in self.labels.items() if v != label}
            for org_id in self.ids_for.get(label, [FAKE_ORG_IDS[label]]):
                self.labels[org_id] = label
        return counts

    def get_org_labels(self):
        return dict(self.labels)

    def record_org_risk_score(self, org_id, result, fetched_at=None):
        if self.lock is not None:
            self.recorded_under_lock.append(self.lock._is_owned())
        self.scores.append((org_id, result))


class Fetcher:
    def __init__(self, outcome=RiskScoreResult(risk_score.OK, 420)):
        self.outcome, self.configs = outcome, []

    def __call__(self, config):
        self.configs.append(config)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


def _org_ctx(tmp_path, db, fetcher, **overrides):
    return _context(tmp_path, db, config_for_org=_config, fetch_risk_score=fetcher, **overrides)


def _run(ctx, label, export_type="vulnerability"):
    export_id = f"exp-{label}-{export_type}"
    _track(ctx, export_id, label)
    orchestrator.run_download_and_load(ctx, export_id, export_type)
    return _row(ctx, export_id)


def test_an_org_load_fetches_with_that_orgs_config_and_stores_under_its_org_id(tmp_path):
    db, fetcher = ScoreFakeDB(), Fetcher()
    ctx = _org_ctx(tmp_path, db, fetcher)

    assert _run(ctx, "japan")["status"] == orchestrator.PHASE_COMPLETE

    assert fetcher.configs == [_config("japan")]
    assert db.scores == [("ORG-JP", RiskScoreResult(risk_score.OK, 420))]


def test_two_orgs_get_their_own_configs_and_rows(tmp_path):
    db, fetcher = ScoreFakeDB(), Fetcher()
    ctx = _org_ctx(tmp_path, db, fetcher)

    _run(ctx, "japan")
    _run(ctx, "us")

    assert [c["api_key"] for c in fetcher.configs] == [FAKE_KEYS["japan"], FAKE_KEYS["us"]]
    assert [org_id for org_id, _ in db.scores] == ["ORG-JP", "ORG-US"]


def test_a_single_org_load_makes_no_fetch(tmp_path):
    db, fetcher = FakeDB(), Fetcher()
    ctx = _context(tmp_path, db, fetch_risk_score=fetcher)

    assert _run(ctx, None)["status"] == orchestrator.PHASE_COMPLETE

    assert fetcher.configs == []


def test_an_org_export_with_no_rows_names_no_org_so_nothing_is_fetched_or_stored(tmp_path):
    db, fetcher = ScoreFakeDB(row_counts={"vulnerabilities": 0}), Fetcher()
    db.labels = {"ORG-OLD": "japan"}
    ctx = _org_ctx(tmp_path, db, fetcher)

    assert _run(ctx, "japan")["status"] == orchestrator.PHASE_COMPLETE

    assert fetcher.configs == []
    assert db.scores == []


@pytest.mark.parametrize("export_type", ["policy", "remediation", "asset_software"])
def test_other_export_types_make_no_fetch_even_when_a_load_step_accepts_them(tmp_path, export_type):
    db, fetcher = ScoreFakeDB(), Fetcher()
    db.labels = {"ORG-JP": "japan"}
    ctx = _org_ctx(tmp_path, db, fetcher, download_and_load=lambda *a, **kw: (3, {"policies": 3}, {}, []))

    assert _run(ctx, "japan", export_type)["status"] == orchestrator.PHASE_COMPLETE

    assert fetcher.configs == []


@pytest.mark.parametrize("export_type", ["policy", "remediation", "asset_software"])
def test_the_real_load_step_refuses_other_types_for_an_org_so_no_fetch_runs(tmp_path, export_type):
    fetcher = Fetcher()
    ctx = _org_ctx(tmp_path, ScoreFakeDB(), fetcher)

    assert _run(ctx, "japan", export_type)["status"] == orchestrator.PHASE_FAILED

    assert fetcher.configs == []


@pytest.mark.parametrize(("org_ids", "recorded"), [(["ORG-JP"], ["ORG-JP"]), (["ORG-JP", "ORG-JP2"], []), ([], [])])
def test_a_score_is_recorded_only_when_exactly_one_org_id_has_the_label(tmp_path, caplog, org_ids, recorded):
    db = ScoreFakeDB()
    db.ids_for = {"japan": org_ids}
    ctx = _org_ctx(tmp_path, db, Fetcher())

    with caplog.at_level(logging.WARNING):
        assert _run(ctx, "japan")["status"] == orchestrator.PHASE_COMPLETE

    assert [org_id for org_id, _ in db.scores] == recorded
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    if recorded:
        assert warnings == []
    else:
        assert warnings == [
            f"Organisation risk score not stored for org 'japan': its label names {len(org_ids)} org IDs, not 1"
        ]
        assert FAKE_KEYS["japan"] not in caplog.text


def test_the_fetch_runs_after_the_load_is_marked_complete(tmp_path, monkeypatch):
    events = []
    real_set_phase = orchestrator.ExportTracker.set_phase

    def _recording_set_phase(self, export_id, phase, **kwargs):
        events.append(phase)
        return real_set_phase(self, export_id, phase, **kwargs)

    monkeypatch.setattr(orchestrator.ExportTracker, "set_phase", _recording_set_phase)
    ctx = _org_ctx(tmp_path, ScoreFakeDB(), lambda config: events.append("fetch") or RiskScoreResult(risk_score.OK, 1))

    _run(ctx, "japan")

    assert "fetch" in events
    assert orchestrator.PHASE_COMPLETE in events[: events.index("fetch")]


def test_the_fetch_runs_outside_the_database_lock_and_the_record_inside_it(tmp_path):
    db = ScoreFakeDB()
    held_during_fetch = []
    ctx = _org_ctx(tmp_path, db, None)
    ctx.fetch_risk_score = lambda config: (
        held_during_fetch.append(ctx.db_lock._is_owned()) or RiskScoreResult(risk_score.OK, 1)
    )
    db.lock = ctx.db_lock

    _run(ctx, "japan")

    assert held_during_fetch == [False]
    assert db.recorded_under_lock == [True]


def _message_without_hook(tmp_path):
    ctx = _org_ctx(tmp_path / "plain", ScoreFakeDB(), None)
    (tmp_path / "plain").mkdir()
    return _run(ctx, "japan")["message"]


def test_a_fetch_that_raises_still_completes_the_load_with_the_same_text_and_records_unavailable(tmp_path, caplog):
    db = ScoreFakeDB()
    ctx = _org_ctx(tmp_path, db, Fetcher(RuntimeError(f"boom with {FAKE_KEYS['japan']}")))

    with caplog.at_level(logging.WARNING):
        row = _run(ctx, "japan")

    assert row["status"] == orchestrator.PHASE_COMPLETE
    assert row["message"] == _message_without_hook(tmp_path)
    assert db.scores == [("ORG-JP", RiskScoreResult(risk_score.UNAVAILABLE, None))]
    assert "risk score" in caplog.text.lower()
    assert FAKE_KEYS["japan"] not in caplog.text


def test_a_recording_failure_still_completes_the_load(tmp_path, caplog):
    db = ScoreFakeDB()

    def _broken(org_id, result, fetched_at=None):
        raise RuntimeError(f"disk full near {FAKE_KEYS['japan']}")

    db.record_org_risk_score = _broken
    ctx = _org_ctx(tmp_path, db, Fetcher())

    with caplog.at_level(logging.WARNING):
        row = _run(ctx, "japan")

    assert row["status"] == orchestrator.PHASE_COMPLETE
    assert row["message"] == _message_without_hook(tmp_path)
    assert "risk score" in caplog.text.lower()
    assert FAKE_KEYS["japan"] not in caplog.text


def test_a_not_enabled_service_stores_its_status_and_changes_nothing_else(tmp_path):
    db = ScoreFakeDB()
    ctx = _org_ctx(tmp_path, db, Fetcher(RiskScoreResult(risk_score.NOT_ENABLED, None)))

    row = _run(ctx, "japan")

    assert row["status"] == orchestrator.PHASE_COMPLETE
    assert row["message"] == _message_without_hook(tmp_path)
    assert db.scores == [("ORG-JP", RiskScoreResult(risk_score.NOT_ENABLED, None))]


def test_the_stored_key_matches_the_org_label_row_of_a_real_load(tmp_path):
    database = VulnerabilityDatabase(str(tmp_path / "real.db"))
    files = tmp_path / "files"
    files.mkdir()

    def _load_step(export_type, status_info, api_key, on_downloaded=None, org_scoped=False, org_label=None):
        _real_load(database, files, FAKE_ORG_IDS[org_label], org_label)
        return 2, {"vulnerabilities": 1, "assets": 1}, {}, []

    ctx = _org_ctx(tmp_path, database, Fetcher(RiskScoreResult(risk_score.OK, 815)), download_and_load=_load_step)

    assert _run(ctx, "japan")["status"] == orchestrator.PHASE_COMPLETE

    scores = database.get_org_risk_scores()
    assert set(scores) == set(database.get_org_labels()) == {"ORG-JP"}
    assert scores["ORG-JP"].risk_score == 815 and scores["ORG-JP"].status == risk_score.OK
    assert isinstance(scores["ORG-JP"], OrgRiskScoreRow) and isinstance(scores["ORG-JP"].fetched_at, datetime)


def test_the_server_wires_the_real_fetch(monkeypatch):
    seen = []
    monkeypatch.setattr(risk_score, "fetch_org_risk_score", lambda config: seen.append(config) or "sentinel")

    ctx = mcp_server._orchestrator_context()

    assert ctx.fetch_risk_score({"api_key": "test-key-1"}) == "sentinel"
    assert seen == [{"api_key": "test-key-1"}]


def test_the_catalogue_refresh_runs_before_the_score_is_recorded(tmp_path, monkeypatch):
    events = []
    monkeypatch.setattr(orchestrator, "_refresh_kev", lambda ctx: events.append("refresh_kev") or "")
    real_record = orchestrator._record_risk_score
    monkeypatch.setattr(orchestrator, "_record_risk_score", lambda *args: events.append("record") or real_record(*args))

    _run(_org_ctx(tmp_path, ScoreFakeDB(), Fetcher()), "japan")

    assert events == ["refresh_kev", "record"]


def test_no_database_records_nothing_and_warns_nothing(tmp_path, caplog):
    ctx = _org_ctx(tmp_path, ScoreFakeDB(), Fetcher())
    ctx.get_db = lambda: None

    with caplog.at_level(logging.WARNING):
        orchestrator._record_risk_score(ctx, "japan", _config("japan"))

    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING] == []


def test_score_fetches_never_run_more_than_the_limit_at_once(tmp_path):
    limit = orchestrator._RISK_SCORE_MAX_CONCURRENT
    release, limit_reached, guard = threading.Event(), threading.Event(), threading.Lock()
    counts = {"active": 0, "peak": 0, "started": 0}

    def fetcher(config):
        with guard:
            counts["active"] += 1
            counts["started"] += 1
            counts["peak"] = max(counts["peak"], counts["active"])
            if counts["active"] == limit:
                limit_reached.set()
        release.wait(timeout=5)
        with guard:
            counts["active"] -= 1
        return RiskScoreResult(risk_score.OK, 1)

    ctx = _org_ctx(tmp_path, ScoreFakeDB(), fetcher)
    threads = [
        threading.Thread(target=orchestrator._record_risk_score, args=(ctx, "japan", _config("japan")))
        for _ in range(limit * 3)
    ]
    for thread in threads:
        thread.start()
    assert limit_reached.wait(timeout=5)
    with guard:
        assert counts["active"] == limit
        assert counts["started"] == limit
    release.set()
    for thread in threads:
        thread.join(timeout=5)

    assert counts["peak"] == limit
    assert counts["started"] == limit * 3
