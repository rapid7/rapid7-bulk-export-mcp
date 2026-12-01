"""Each org's risk score is stored per attempt, kept out of user-facing table lists, and survives compaction."""

from datetime import datetime

import pytest

from src import risk_score
from src.duckdb_loader import ORG_RISK_SCORE_TABLE, OrgRiskScoreRow, VulnerabilityDatabase
from src.risk_score import RiskScoreResult
from tests.test_org_labels import _load

MONDAY = datetime(2026, 9, 21, 9, 0)
FRIDAY = datetime(2026, 9, 25, 17, 30)


@pytest.fixture
def db(tmp_path):
    database = VulnerabilityDatabase(str(tmp_path / "scores.db"))
    yield database
    database.close()


@pytest.mark.parametrize(
    ("status", "score"),
    [
        (risk_score.OK, 0),
        (risk_score.OK, 437),
        (risk_score.OK, 1000),
        (risk_score.NO_SCORE, None),
        (risk_score.NOT_ENABLED, None),
        (risk_score.NOT_PERMITTED, None),
        (risk_score.UNAVAILABLE, None),
        (risk_score.NOT_SUPPORTED, None),
        (risk_score.INVALID, None),
    ],
)
def test_each_status_round_trips(db, status, score):
    db.record_org_risk_score("ORG-A", RiskScoreResult(status, score), fetched_at=MONDAY)

    assert db.get_org_risk_scores() == {"ORG-A": OrgRiskScoreRow("ORG-A", score, status, MONDAY)}


def test_a_failed_attempt_overwrites_a_good_score_so_a_stale_score_never_shows_as_current(db):
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.OK, 612), fetched_at=MONDAY)
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.UNAVAILABLE, None), fetched_at=FRIDAY)

    assert db.get_org_risk_scores() == {"ORG-A": OrgRiskScoreRow("ORG-A", None, risk_score.UNAVAILABLE, FRIDAY)}


def test_two_orgs_keep_their_own_rows(db):
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.OK, 100), fetched_at=MONDAY)
    db.record_org_risk_score("ORG-B", RiskScoreResult(risk_score.NOT_ENABLED, None), fetched_at=FRIDAY)

    assert db.get_org_risk_scores() == {
        "ORG-A": OrgRiskScoreRow("ORG-A", 100, risk_score.OK, MONDAY),
        "ORG-B": OrgRiskScoreRow("ORG-B", None, risk_score.NOT_ENABLED, FRIDAY),
    }


def test_fetched_at_defaults_to_now_in_utc(db, monkeypatch):
    from src import duckdb_loader

    monkeypatch.setattr(duckdb_loader, "utc_now", lambda: FRIDAY)
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.NO_SCORE, None))

    assert db.get_org_risk_scores()["ORG-A"].fetched_at == FRIDAY


@pytest.mark.parametrize(
    ("status", "score"),
    [
        ("made_up", None),
        ("", None),
        (risk_score.OK, None),
        (risk_score.OK, -1),
        (risk_score.OK, 1001),
        (risk_score.OK, 12.5),
        (risk_score.OK, "12"),
        (risk_score.OK, True),
        (risk_score.NO_SCORE, 10),
        (risk_score.UNAVAILABLE, 0),
    ],
)
def test_an_invalid_result_is_a_programming_error(db, status, score):
    with pytest.raises(ValueError):
        db.record_org_risk_score("ORG-A", RiskScoreResult(status, score), fetched_at=MONDAY)

    assert db.get_org_risk_scores() == {}


def test_a_database_without_the_table_reads_as_empty(db):
    assert db.get_org_risk_scores() == {}


def test_purge_removes_the_scores(db):
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.OK, 300), fetched_at=MONDAY)

    db.purge()

    assert db.get_org_risk_scores() == {}


def test_compaction_keeps_the_scores(db):
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.OK, 300), fetched_at=MONDAY)

    db.compact()

    assert db.get_org_risk_scores() == {"ORG-A": OrgRiskScoreRow("ORG-A", 300, risk_score.OK, MONDAY)}


def test_a_write_after_compaction_still_replaces_the_row(db):
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.OK, 300), fetched_at=MONDAY)
    db.compact()

    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.NOT_PERMITTED, None), fetched_at=FRIDAY)

    assert db.get_org_risk_scores() == {"ORG-A": OrgRiskScoreRow("ORG-A", None, risk_score.NOT_PERMITTED, FRIDAY)}
    assert db.query(f"SELECT COUNT(*) AS n FROM {ORG_RISK_SCORE_TABLE}") == [{"n": 1}]


def test_the_reader_returns_every_stored_row_including_an_org_no_longer_labelled(db, tmp_path):
    _load(db, tmp_path, "ORG-NEW", "fogcutter")
    db.record_org_risk_score("ORG-OLD", RiskScoreResult(risk_score.OK, 300), fetched_at=MONDAY)

    assert set(db.get_org_labels()) == {"ORG-NEW"}
    assert set(db.get_org_risk_scores()) == {"ORG-OLD"}


def test_the_table_is_not_listed_as_rapid7_data(db, tmp_path):
    _load(db, tmp_path, "ORG-A", "fogcutter")
    db.record_org_risk_score("ORG-A", RiskScoreResult(risk_score.OK, 300), fetched_at=MONDAY)

    assert ORG_RISK_SCORE_TABLE not in db.get_schema()
    assert ORG_RISK_SCORE_TABLE not in db.get_stats()
    assert "vulnerabilities" in db.get_schema()
