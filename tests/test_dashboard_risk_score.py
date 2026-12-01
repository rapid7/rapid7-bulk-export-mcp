"""The report's organisation risk score: the stored 0 to 1000 score when any organisation has a current one.

Score mode is on when at least one organisation in the vulnerability data has a current score with
status ok. Otherwise the report is byte for byte what it was before scores existed, which the golden
files pin. All keys and labels here are fake.
"""

import hashlib
import os
import re
import subprocess  # nosec B404: runs this test file under another time zone
import sys
import time
from datetime import date, datetime, timedelta, timezone
from html import escape
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import dashboard_queries
from src import risk_score as rs
from src.dashboard_queries import CARDS, run_card
from src.dashboard_queries import _loaded_today as REAL_LOADED_TODAY
from src.dashboard_report import render_report
from src.duckdb_loader import VulnerabilityDatabase
from src.report_charts import dot_plot

AS_OF = datetime(2026, 9, 23)
FOUND = datetime(2026, 9, 1)
GENERATED = "2026-09-23T09:00:00+00:00"
GOLDEN = Path(__file__).parent / "fixtures"

# org_id, label, asset risk scores. Asset means are 200, 50 and 360: none of them is a stored score below.
MULTI_ORGS = [("ORG-A", "alpha", [100.0, 300.0]), ("ORG-B", "bravo", [50.0]), ("ORG-C", "charlie", [700.0, 20.0])]


def _files(directory, org_id, risks):
    assets = [f"{org_id}-asset-{i}" for i in range(len(risks))]
    vulns = Path(directory) / f"{org_id}-vulns.parquet"
    pq.write_table(
        pa.table(
            {
                "orgId": [org_id] * len(assets),
                "assetId": assets,
                "vulnId": [f"V{i}" for i in range(len(assets))],
                "cvssV3Severity": ["High"] * len(assets),
                "hasExploits": [False] * len(assets),
                "firstFoundTimestamp": pa.array([FOUND] * len(assets), pa.timestamp("us")),
                "reintroducedTimestamp": pa.array([None] * len(assets), pa.timestamp("us")),
            }
        ),
        vulns,
    )
    asset_file = Path(directory) / f"{org_id}-assets.parquet"
    pq.write_table(pa.table({"orgId": [org_id] * len(assets), "assetId": assets, "riskScore": risks}), asset_file)
    return {"asset_vulnerability": [str(vulns)], "asset": [str(asset_file)]}


def _multi_org_db(tmp_path, orgs):
    """Each org loaded on its own with its label, as a multi-org refresh does."""
    db = VulnerabilityDatabase(str(Path(tmp_path) / "risk.db"))
    for org_id, label, risks in orgs:
        db.load_parquet_files_by_prefix(_files(tmp_path, org_id, risks), org_scoped=True, org_label=label)
    return db


def _single_org_db(tmp_path):
    db = VulnerabilityDatabase(str(Path(tmp_path) / "single.db"))
    db.load_parquet_files_by_prefix(_files(tmp_path, "ORG-A", [100.0, 300.0]))
    return db


def _store(db, org_id, status, score=None, after=timedelta(seconds=1)):
    """Store an attempt fetched ``after`` the org's vulnerability load (negative: before it, so stale)."""
    loaded = db.get_org_load_metadata("vulnerabilities")[org_id]
    db.record_org_risk_score(org_id, rs.RiskScoreResult(status, score), fetched_at=loaded + after)


def _no_current_score_db(tmp_path):
    """Multi-org, with a score table that holds no current ok score: one not enabled, one stale, one never fetched."""
    db = _multi_org_db(tmp_path, MULTI_ORGS)
    _store(db, "ORG-A", rs.NOT_ENABLED)
    _store(db, "ORG-B", rs.OK, 640, after=timedelta(hours=-1))
    return db


def _report(db, complete=True, **kwargs):
    cards = [run_card(db, name, as_of=AS_OF) for name in CARDS]
    return render_report(cards, GENERATED, coverage_complete=complete, **kwargs)


@pytest.fixture(autouse=True)
def _every_load_is_today(monkeypatch):
    """No test reads the wall clock for "loaded today", so a run across local midnight cannot flake.

    A test of the local day passes its own today and zone to REAL_LOADED_TODAY.
    """
    monkeypatch.setattr(dashboard_queries, "_loaded_today", lambda stamp, today=None, zone=None: True)


def _fixed_day(monkeypatch, today, zone=timezone.utc):
    monkeypatch.setattr(
        dashboard_queries, "_loaded_today", lambda stamp: REAL_LOADED_TODAY(stamp, today=today, zone=zone)
    )


LEGACY_CASES = {
    "golden_report_multi_org_no_current_score.html": _no_current_score_db,
    "golden_report_single_org.html": _single_org_db,
}


def _without_font_bytes(html):
    """The embedded font payload as its SHA-256, so a golden file stays small and pins the font all the same."""
    return re.sub(
        r"url\(data:font/woff2;base64,([A-Za-z0-9+/=]+)\)",
        lambda m: f"url(data:font/woff2;sha256,{hashlib.sha256(m.group(1).encode('ascii')).hexdigest()})",
        html,
    )


@pytest.mark.parametrize("name", sorted(LEGACY_CASES))
def test_without_a_current_ok_score_the_report_is_unchanged(tmp_path, name):
    db = LEGACY_CASES[name](tmp_path)
    try:
        html = _without_font_bytes(_report(db))
    finally:
        db.close()

    if os.environ.get("UPDATE_GOLDEN") == "1":
        (GOLDEN / name).write_text(html, encoding="utf-8")
    assert html == (GOLDEN / name).read_text(encoding="utf-8")


SCORED_ORGS = [
    ("ORG-A", "alpha", [111.0, 333.0]),
    ("ORG-B", "bravo", [77.0]),
    ("ORG-C", "charlie", [701.0, 43.0]),
]
ASSET_FIGURES = {111, 333, 222, 77, 701, 43, 372}
"""Every asset score, mean, median and max above. None of them may reach a risk card in score mode."""
STORED = {"ORG-A": 640, "ORG-B": 910}
LEAD_COLOURS = ("#77b8ec", "#ff3d82", "#7262c4")
MUTED = "rgba(248,250,250,0.38)"


def _mixed_db(tmp_path, third=(rs.NOT_ENABLED, None)):
    """Two orgs with a current ok score, ranked against their asset means (A 222, B 77, C 372), and one without."""
    db = _multi_org_db(tmp_path, SCORED_ORGS)
    for org_id, score in STORED.items():
        _store(db, org_id, rs.OK, score)
    if third is not None:
        _store(db, "ORG-C", *third)
    return db


def _scores_db(tmp_path, scores):
    """One labelled org per score, each with a current ok score, named org00, org01 and so on."""
    orgs = [(f"ORG-{i:02d}", f"org{i:02d}", [10.0]) for i in range(len(scores))]
    db = _multi_org_db(tmp_path, orgs)
    for (org_id, _, _), score in zip(orgs, scores):
        _store(db, org_id, rs.OK, score)
    return db


def _card_result(db, card):
    return run_card(db, card, as_of=AS_OF)


def _section(html, card):
    return re.search(rf'<section class="card" id="{card}">.*?</section>', html, re.S).group(0)


def _svg(section):
    return re.search(r"<svg.*?</svg>", section, re.S).group(0)


def _dots(section):
    return re.findall(r'<g class="series[^"]*" data-series="([^"]+)" data-colour="[^"]+"><circle ([^>]*)>', section)


def _dot_values(section):
    return {name: re.search(r'data-value="([^"]*)"', attrs).group(1) for name, attrs in _dots(section)}


def _comparison(section):
    rows = re.findall(r"<tr>(<td>.*?)</tr>", section)
    return [
        (re.sub(r"<[^>]+>", "", cells[0]), re.sub(r"<[^>]+>", "", cells[1]))
        for cells in (re.findall(r"<td[^>]*>.*?</td>", row) for row in rows)
    ]


def _swatches(html):
    return dict(
        (name, colour)
        for colour, name in re.findall(r'class="swatch" style="background:([^"]+)"></span>([^<]+)<', html)
    )


def test_a_database_without_a_score_table_stays_in_legacy_mode(tmp_path):
    db = _multi_org_db(tmp_path, SCORED_ORGS)
    try:
        result = _card_result(db, "org_risk_distribution")
    finally:
        db.close()

    assert "risk_score_mode" not in result
    assert set(result["results"]["by_org"][0]) == {"orgId", "assets", "mean_risk", "median_risk", "max_risk"}


def test_score_mode_uses_no_asset_score_on_either_risk_card(tmp_path):
    db = _mixed_db(tmp_path)
    try:
        risk, comparison = _card_result(db, "org_risk_distribution"), _card_result(db, "org_comparison")
    finally:
        db.close()

    assert risk["risk_score_mode"] is comparison["risk_score_mode"] is True
    columns = {key for rows in risk["results"].values() for row in rows for key in row}
    assert not columns & {"mean_risk", "median_risk", "max_risk", "median_of_org_means", "assets"}
    shown = {row["orgId"]: row["risk_score"] for row in comparison["results"]["by_org"]}
    assert shown == {"ORG-A": 640, "ORG-B": 910, "ORG-C": None}


def test_by_org_lists_only_current_ok_scores_highest_first(tmp_path):
    db = _scores_db(tmp_path, [0, 120, 120, 500, 999, 1000])
    try:
        result = _card_result(db, "org_risk_distribution")["results"]
    finally:
        db.close()

    assert [(row["orgId"], row["org_risk_score"], row["score_status"]) for row in result["by_org"]] == [
        ("ORG-05", 1000, "ok"),
        ("ORG-04", 999, "ok"),
        ("ORG-03", 500, "ok"),
        ("ORG-01", 120, "ok"),
        ("ORG-02", 120, "ok"),
        ("ORG-00", 0, "ok"),
    ]
    assert result["portfolio_median"] == [{"median_risk_score": 310.0, "scored": 6, "total": 6}]


@pytest.mark.parametrize(("scores", "median", "shown"), [([499, 500], 499.5, "500"), ([500, 501], 500.5, "501")])
def test_the_median_rounds_half_up_on_the_chart(tmp_path, scores, median, shown):
    db = _scores_db(tmp_path, scores)
    try:
        assert (
            _card_result(db, "org_risk_distribution")["results"]["portfolio_median"][0]["median_risk_score"] == median
        )
        section = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert re.findall(r">(median [^<]*)<", _svg(section)) == [f"median {shown}"]


def test_the_chart_the_tables_and_the_leads_all_show_the_stored_scores(tmp_path):
    db = _mixed_db(tmp_path)
    try:
        html = _report(db)
    finally:
        db.close()
    risk, comparison = _section(html, "org_risk_distribution"), _section(html, "org_comparison")

    assert _dot_values(risk) == {"bravo": "910", "alpha": "640"}
    assert _comparison(comparison) == [("bravo", "910"), ("alpha", "640"), ("charlie", "")]
    assert _swatches(comparison) == {"bravo": LEAD_COLOURS[0], "alpha": LEAD_COLOURS[1], "charlie": MUTED}


@pytest.mark.parametrize(
    "third",
    [
        pytest.param(None, id="never fetched"),
        pytest.param((rs.OK, 990, timedelta(hours=-1)), id="stale"),
        pytest.param((rs.NOT_PERMITTED, None), id="not ok"),
    ],
)
def test_an_org_without_a_current_score_is_off_the_chart_last_in_the_table_and_never_leads(tmp_path, third):
    db = _mixed_db(tmp_path, third)
    try:
        html = _report(db)
    finally:
        db.close()
    risk, comparison = _section(html, "org_risk_distribution"), _section(html, "org_comparison")

    assert "charlie" not in _dot_values(risk)
    assert _comparison(comparison)[-1] == ("charlie", "")
    assert _swatches(html)["charlie"] == MUTED
    assert re.search(r'<g class="series[^"]*" data-series="charlie" data-colour="#9aa5aa">', html)
    assert "Risk score available for 2 of 3 organisations." in risk


def test_each_org_without_a_score_is_named_with_the_coverage_tool_reason(tmp_path):
    from src.risk_score_coverage import REASONS, STALE

    db = _mixed_db(tmp_path, (rs.OK, 990, timedelta(hours=-1)))
    try:
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert f'<p class="inlinenote">charlie: {escape(REASONS[STALE])}.</p>' in risk


@pytest.mark.parametrize(("third", "everyone"), [((rs.NOT_ENABLED, None), False), ((rs.OK, 100), True)])
def test_the_median_and_highest_need_every_organisation_scored_and_a_partial_set_warns(tmp_path, third, everyone):
    from src.risk_score_coverage import COMPARE_WARNING

    db = _mixed_db(tmp_path, third)
    try:
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()
    svg = _svg(risk)

    assert re.findall(r">(median [^<]*)<", svg) == (["median 640"] if everyone else [])
    assert (">highest 910<" in svg) is everyone
    note = '<p class="inlinenote">Risk score available for 2 of 3 organisations.</p>'
    assert (f'{note}\n<p class="inlinenote">{escape(COMPARE_WARNING)}</p>' in risk) is not everyone
    assert (COMPARE_WARNING in risk) is not everyone


def test_one_scored_organisation_gives_no_median_and_no_highest_label(tmp_path):
    db = _multi_org_db(tmp_path, SCORED_ORGS)
    _store(db, "ORG-A", rs.OK, 640)
    try:
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert "median" not in _svg(risk)
    assert "highest" not in _svg(risk)
    assert "Risk score available for 1 of 3 organisations." in risk


def test_score_mode_copy_names_the_stored_score_and_drops_the_stand_in(tmp_path):
    db = _mixed_db(tmp_path)
    try:
        risk, comparison = _card_result(db, "org_risk_distribution"), _card_result(db, "org_comparison")
    finally:
        db.close()

    assert risk["description"] == (
        "One mark per organisation on a shared 0 to 1000 scale, with the median highlighted. "
        "Hover or click an organisation to see its name and risk score."
    )
    for phrase in ("0 to 1000", "organisation of the key", "fetched when the data was loaded"):
        assert phrase in risk["definition"]
    assert "stand" not in risk["definition"] and "mean asset" not in risk["definition"]
    assert comparison["description"] == "Every selected organisation. Default sorted by risk score."
    assert "mean asset" not in comparison["definition"]
    assert "0 to 1000" in comparison["definition"]


def test_no_asset_score_figure_reaches_either_risk_card(tmp_path):
    db = _mixed_db(tmp_path)
    try:
        html = _report(db)
    finally:
        db.close()

    for card in ("org_risk_distribution", "org_comparison"):
        section = _section(html, card)
        text = (
            " ".join(re.findall(r">([^<]*)<", section)) + " " + " ".join(re.findall(r'data-value="([^"]*)"', section))
        )
        numbers = {int(n.replace(",", "")) for n in re.findall(r"\d[\d,]*", text)}
        assert not numbers & ASSET_FIGURES, (card, numbers & ASSET_FIGURES)
    risk = _section(html, "org_risk_distribution")
    assert set(_dot_values(risk).values()) <= {str(v) for v in STORED.values()}
    table = risk.split("<summary>By organisation</summary>")[1]
    assert re.findall(r'<td class="n">([^<]*)</td>', table) == ["910", "640", ""]


def test_the_by_organisation_table_shows_the_score_and_a_status_word(tmp_path):
    db = _mixed_db(tmp_path)
    try:
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()
    table = risk.split("<summary>By organisation</summary>")[1]

    assert re.findall(r"<th[^>]*>([^<]*)</th>", table) == ["Organisation", "Risk score (0 to 1000)", "Status"]
    assert "<td>not enabled</td>" in table


def test_every_score_on_the_risk_card_is_a_whole_number(tmp_path):
    db = _scores_db(tmp_path, [0, 120, 120, 500, 999, 1000])
    try:
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()
    svg = _svg(risk)

    ticks = re.findall(r'text-anchor="middle">([^<]*)</text>', svg)
    assert ticks[-5:] == ["0", "250", "500", "750", "1,000"]
    for value in re.findall(r'data-value="([^"]*)"', svg) + ticks[-5:]:
        assert re.fullmatch(r"[\d,]+", value), value
    assert re.findall(r'data-metric="([^"]*)"', svg) == ["Risk score"] * 6
    assert re.search(r">median [\d,]+<", svg)


def test_partial_coverage_keeps_its_wording_in_score_mode(tmp_path):
    db = _mixed_db(tmp_path)
    try:
        excluded = _report(db, excluded=["delta (eu): region unavailable."], configured_count=4)
        incomplete = _report(db, complete=False, coverage_message="delta is missing.")
    finally:
        db.close()

    assert "<strong>Coverage: 3 of 4 organisations.</strong> delta (eu): region unavailable." in excluded
    assert "Figures below exclude it.</div>" in excluded
    assert '<p class="scope">3 of 4 organisations</p>' in _section(excluded, "org_risk_distribution")
    risk = _section(incomplete, "org_risk_distribution")
    assert "<strong>Median.</strong> Left out: this combines organisations, and coverage is incomplete." in risk
    assert "highest" not in _svg(risk) and "median" not in _svg(risk)


def _sql_current(db):
    return {row["orgId"] for row in _card_result(db, "org_risk_distribution")["results"]["by_org"]}


def _python_current(db):
    from src.risk_score_coverage import current_org_risk_scores

    labels = db.get_org_labels()
    in_data = {row["orgId"] for row in db.query('SELECT DISTINCT "orgId" FROM vulnerabilities')}
    return {
        org
        for org, row in current_org_risk_scores(db).items()
        if row.status == rs.OK
        and type(row.risk_score) is int
        and rs.MIN_SCORE <= row.risk_score <= rs.MAX_SCORE
        and org in labels
        and org in in_data
    }


AGREEMENT_CASES = {
    "ORG-A": ("after", rs.OK, timedelta(seconds=1), True),
    "ORG-B": ("equal", rs.OK, timedelta(0), True),
    "ORG-C": ("before", rs.OK, timedelta(microseconds=-1), False),
    "ORG-D": ("no load time", rs.OK, timedelta(seconds=1), False),
    "ORG-E": ("not ok", rs.NOT_ENABLED, timedelta(seconds=1), False),
    "ORG-F": ("legacy stamp, after", rs.OK, timedelta(seconds=1), True),
    "ORG-G": ("legacy stamp, before", rs.OK, timedelta(seconds=-1), False),
    "ORG-H": ("out of range", rs.OK, timedelta(seconds=1), False),
}
_RAW_SCORES = {"out of range": 1500}
"""Cases stored with raw SQL, because record_org_risk_score refuses them."""


def test_sql_and_python_agree_on_which_scores_are_current(tmp_path):
    _assert_agreement(tmp_path, AGREEMENT_CASES)


_FAR_ZONE = "Asia/Kolkata"
_FAR_OFFSET = 19800


def test_legacy_stamps_agree_away_from_utc(tmp_path):
    """DuckDB reads the zone once per process, so this runs the legacy cases in a child process in a far zone."""
    legacy = {org: case for org, case in AGREEMENT_CASES.items() if case[0].startswith("legacy")}
    if os.environ.get("RISK_SCORE_TZ_CHILD") == "1":
        if time.localtime().tm_gmtoff != _FAR_OFFSET:
            pytest.skip(f"the zone {_FAR_ZONE} is not available here")
        _assert_agreement(tmp_path, legacy)
        return
    _check_child(_run_child(f"{__file__}::{sys._getframe().f_code.co_name}", {"TZ": _FAR_ZONE}))


def _run_child(node, env, run=subprocess.run):
    try:
        return run(  # nosec B603: fixed arguments, this interpreter and this file
            [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", node],
            env={**os.environ, **env, "RISK_SCORE_TZ_CHILD": "1"},
            capture_output=True,
            text=True,
            cwd=Path(__file__).parent.parent,
            timeout=120,
        )
    except subprocess.TimeoutExpired:
        pytest.fail(f"the child pytest under {env.get('TZ')} did not finish within 120 s")


def _check_child(child):
    """Skip when the child skipped, which means the zone is missing, and fail only when it failed."""
    output = child.stdout[-3000:] + child.stderr[-2000:]
    if child.returncode == 0 and re.search(r"\b1 skipped\b", child.stdout) and " passed" not in child.stdout:
        pytest.skip(f"the child pytest skipped: {output.strip().splitlines()[-1]}")
    assert child.returncode == 0 and " passed" in child.stdout, output


@pytest.mark.parametrize(
    ("returncode", "stdout", "outcome"),
    [
        (0, "1 passed in 0.5s", "passed"),
        (0, "1 skipped in 0.1s", "skipped"),
        (1, "1 failed in 0.5s", "failed"),
        (0, "no tests ran in 0.1s", "failed"),
    ],
)
def test_the_far_zone_child_skips_or_fails_as_it_did(returncode, stdout, outcome):
    child = subprocess.CompletedProcess([], returncode, stdout, "")
    try:
        _check_child(child)
        seen = "passed"
    except pytest.skip.Exception:
        seen = "skipped"
    except AssertionError:
        seen = "failed"
    assert seen == outcome


def test_a_child_that_hangs_fails_with_a_clear_message():
    def hang(*args, **kwargs):
        raise subprocess.TimeoutExpired(args[0], kwargs["timeout"])

    with pytest.raises(pytest.fail.Exception, match="did not finish within 120 s"):
        _run_child("node", {"TZ": _FAR_ZONE}, run=hang)


def _assert_agreement(tmp_path, cases):
    from src.db_utils import duckdb_connection

    db = _multi_org_db(tmp_path, [(org, case[0], [10.0]) for org, case in cases.items()])
    if not any(case[3] for case in cases.values()):
        raise AssertionError("score mode needs one current case")
    for org, (name, status, after, _) in cases.items():
        if name in _RAW_SCORES:
            loaded = db.get_org_load_metadata("vulnerabilities")[org]
            with duckdb_connection(db.db_path) as conn:
                conn.execute(
                    "INSERT INTO _org_risk_score VALUES (?, ?, ?, ?)", [org, _RAW_SCORES[name], status, loaded + after]
                )
            continue
        _store(db, org, status, 500 if status == rs.OK else None, after=after)
    db.record_org_risk_score("ORG-ORPHAN", rs.RiskScoreResult(rs.OK, 700), fetched_at=datetime(2999, 1, 1))
    loaded = db.get_org_load_metadata("vulnerabilities")
    with duckdb_connection(db.db_path) as conn:
        conn.execute("DELETE FROM _org_load_metadata WHERE org_id = 'ORG-D'")
        for org in [org for org in cases if cases[org][0].startswith("legacy")]:
            local = loaded[org].replace(tzinfo=timezone.utc).astimezone().replace(tzinfo=None)
            conn.execute("UPDATE _org_load_metadata SET loaded_at = ?, in_utc = FALSE WHERE org_id = ?", [local, org])
    try:
        sql, python = _sql_current(db), _python_current(db)
    finally:
        db.close()

    assert sql == python == {org for org, case in cases.items() if case[3]}


def _whole_text(value):
    return f"{round(value):,}"


def test_the_fixed_axis_puts_0_at_the_left_edge_and_1000_at_the_right():
    rows = [{"orgId": "a", "score": 500}, {"orgId": "b", "score": 600}]
    svg = dot_plot(rows, "score", "orgId", {}, _whole_text, domain=(0, 1000))

    ticks = re.findall(
        r'<text x="([\d.]+)" y="\d+" font-size="11" fill="[^"]+" text-anchor="middle">([^<]*)</text>', svg
    )
    assert ticks == [("40.00", "0"), ("270.00", "250"), ("500.00", "500"), ("730.00", "750"), ("960.00", "1,000")]
    assert re.search(r'<line x1="40" y1="\d+" x2="960"', svg)
    assert re.search(r'data-series="a"[^>]*><circle cx="500.00"', svg)


def test_twelve_tied_organisations_give_twelve_distinct_circles():
    rows = [{"orgId": f"org{i:02d}", "score": 420} for i in range(12)]
    svg = dot_plot(rows, "score", "orgId", {}, _whole_text, domain=(0, 1000))

    circles = re.findall(r'<circle cx="([\d.]+)" cy="([\d.]+)"', svg)
    assert len(circles) == 12 and len(set(circles)) == 12
    assert {cx for cx, _ in circles} == {"426.40"}
    assert re.findall(r'viewBox="0 0 1000 (\d+)"', svg) == [str(160 + (12 - 5) * 13)]


def _raising_vulnerabilities(db):
    """Swap the vulnerability table for a view that fails when read, so a test sees any scan of it."""
    from src.db_utils import duckdb_connection

    with duckdb_connection(db.db_path) as conn:
        conn.execute("ALTER TABLE vulnerabilities RENAME TO vulnerabilities_real")
        conn.execute(
            "CREATE VIEW vulnerabilities AS SELECT CAST(error('vulnerabilities was read') AS VARCHAR) AS \"orgId\" "
            "FROM vulnerabilities_real"
        )


def test_the_score_mode_check_reads_only_the_small_score_tables(tmp_path):
    from src.dashboard_queries import _current_score_orgs, _score_loaded_at

    db = _mixed_db(tmp_path)
    _raising_vulnerabilities(db)
    try:
        assert _current_score_orgs(db, _score_loaded_at(db)) == {"ORG-A", "ORG-B"}
    finally:
        db.close()


def test_a_current_score_for_an_org_with_no_vulnerability_data_does_not_turn_score_mode_on(tmp_path):
    from src.db_utils import duckdb_connection

    db = _multi_org_db(tmp_path, SCORED_ORGS)
    loaded = db.get_org_load_metadata("vulnerabilities")["ORG-A"]
    with duckdb_connection(db.db_path) as conn:
        conn.execute("INSERT INTO _org_labels VALUES ('ORG-X', 'xray', ?)", [loaded])
        conn.execute("INSERT INTO _org_load_metadata VALUES ('vulnerabilities', 'ORG-X', ?, TRUE)", [loaded])
    db.record_org_risk_score("ORG-X", rs.RiskScoreResult(rs.OK, 500), fetched_at=loaded + timedelta(seconds=1))
    try:
        result = _card_result(db, "org_risk_distribution")
    finally:
        db.close()

    assert "risk_score_mode" not in result


def _reason_in_coverage_tool(db, label, loaded_today):
    from src.risk_score_coverage import build_risk_score_coverage

    coverage = build_risk_score_coverage(
        [label],
        [label] if loaded_today else [],
        db.get_org_labels(),
        db.get_org_risk_scores(),
        db.get_org_load_metadata("vulnerabilities"),
        loaded_empty=(),
    )
    return coverage.entries[0].status, coverage.entries[0].reason


@pytest.mark.parametrize(("days_old", "expected"), [(7, "not_fetched"), (0, "pending")])
def test_an_org_with_no_score_row_reads_as_the_coverage_tool_reads_it(tmp_path, monkeypatch, days_old, expected):
    from src.db_utils import duckdb_connection

    today = date(2026, 12, 1)
    _fixed_day(monkeypatch, today)
    db = _mixed_db(tmp_path, third=None)
    with duckdb_connection(db.db_path) as conn:
        conn.execute(
            "UPDATE _org_load_metadata SET loaded_at = ? WHERE org_id = 'ORG-C'",
            [datetime(2026, 12, 1, 12, 0) - timedelta(days=days_old)],
        )
    try:
        status, reason = _reason_in_coverage_tool(db, "charlie", loaded_today=not days_old)
        missing = _card_result(db, "org_risk_distribution")["risk_score_missing"]
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert status == expected
    assert missing == [{"orgId": "ORG-C", "status": expected, "reason": reason}]
    assert f'<p class="inlinenote">charlie: {escape(reason)}.</p>' in risk


def test_an_org_without_a_label_is_never_scored(tmp_path):
    from src.db_utils import duckdb_connection
    from src.risk_score_coverage import NOT_RECORDED, REASONS

    db = _mixed_db(tmp_path, third=(rs.OK, 990))
    with duckdb_connection(db.db_path) as conn:
        conn.execute("DELETE FROM _org_labels WHERE org_id = 'ORG-C'")
    try:
        result = _card_result(db, "org_risk_distribution")
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert [row["orgId"] for row in result["results"]["by_org"]] == ["ORG-B", "ORG-A"]
    assert "ORG-C" not in _dot_values(risk)
    assert f'<p class="inlinenote">ORG-C: {escape(REASONS[NOT_RECORDED])}.</p>' in risk


def test_a_valid_score_with_a_status_other_than_ok_is_never_used(tmp_path):
    from src.db_utils import duckdb_connection

    db = _mixed_db(tmp_path, third=None)
    loaded = db.get_org_load_metadata("vulnerabilities")["ORG-C"]
    with duckdb_connection(db.db_path) as conn:
        conn.execute(
            "INSERT INTO _org_risk_score VALUES ('ORG-C', 990, 'no_score', ?)", [loaded + timedelta(seconds=1)]
        )
    try:
        by_org = _card_result(db, "org_risk_distribution")["results"]["by_org"]
        comparison = _card_result(db, "org_comparison")["results"]["by_org"]
    finally:
        db.close()

    assert "ORG-C" not in {row["orgId"] for row in by_org}
    assert {row["orgId"]: row["risk_score"] for row in comparison}["ORG-C"] is None


HOSTILE = "a<b\"&'"


def test_hostile_labels_and_reasons_stay_text(tmp_path, monkeypatch):
    from src import risk_score_coverage

    monkeypatch.setitem(risk_score_coverage.REASONS, rs.NOT_ENABLED, f"refused {HOSTILE}")
    orgs = [("ORG-A", HOSTILE, [10.0]), ("ORG-B", "bravo", [10.0]), ("ORG-C", f"x{HOSTILE}", [10.0])]
    db = _multi_org_db(tmp_path, orgs)
    _store(db, "ORG-A", rs.OK, 640)
    _store(db, "ORG-B", rs.OK, 910)
    _store(db, "ORG-C", rs.NOT_ENABLED)
    try:
        html = _report(db)
    finally:
        db.close()
    risk = _section(html, "org_risk_distribution")
    safe = escape(HOSTILE)

    assert f'<p class="inlinenote">x{safe}: refused {safe}.</p>' in risk
    assert f'data-series="{safe}"' in _svg(risk)
    assert f'<span data-series="{safe}"><i style="background:#ff3d82"></i>{safe}</span>' in risk
    assert '<b"' not in html


@pytest.mark.parametrize("org_id", [None, ""])
def test_an_org_with_no_id_gets_a_fixed_name_in_the_note(tmp_path, org_id):
    from src.db_utils import duckdb_connection

    db = _mixed_db(tmp_path)
    with duckdb_connection(db.db_path) as conn:
        conn.execute(
            'INSERT INTO vulnerabilities ("orgId", "assetId", "vulnId", "cvssV3Severity") VALUES (?, ?, ?, ?)',
            [org_id, "X1", "V9", "High"],
        )
    try:
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert '<p class="inlinenote">: ' not in risk
    assert re.search(r'<p class="inlinenote">\(no organisation\): [^<]+\.</p>', risk)
    assert "Risk score available for 2 of 4 organisations." in risk


DECEMBER_2_0100_UTC = datetime(2026, 12, 2, 1, 0)
LOCAL_DAY_CASES = [
    pytest.param(DECEMBER_2_0100_UTC, "America/Los_Angeles", date(2026, 12, 1), True, id="Pacific evening load"),
    pytest.param(DECEMBER_2_0100_UTC, "America/Los_Angeles", date(2026, 12, 2), False, id="Pacific next morning"),
    pytest.param(datetime(2026, 12, 1, 20, 0), "Asia/Kolkata", date(2026, 12, 2), True, id="Kolkata before 05:30"),
    pytest.param(datetime(2026, 12, 1, 12, 0), "UTC", date(2026, 12, 1), True, id="same day"),
    pytest.param(datetime(2026, 11, 30, 12, 0), "UTC", date(2026, 12, 1), False, id="previous day"),
]


def _zone(name):
    zoneinfo = pytest.importorskip("zoneinfo")
    try:
        return zoneinfo.ZoneInfo(name)
    except zoneinfo.ZoneInfoNotFoundError:
        pytest.skip(f"the zone {name} is not available here")


@pytest.mark.parametrize(("stamp", "zone", "today", "expected"), LOCAL_DAY_CASES)
def test_loaded_today_uses_the_local_date_as_the_export_tracker_does(stamp, zone, today, expected):
    assert REAL_LOADED_TODAY(stamp, today=today, zone=_zone(zone)) is expected


@pytest.mark.parametrize(("stamp", "zone", "today", "expected"), LOCAL_DAY_CASES)
def test_the_report_note_and_the_coverage_tool_agree_near_midnight(tmp_path, monkeypatch, stamp, zone, today, expected):
    """The coverage tool takes loaded-today from the tracker, which records the local date of each load."""
    import functools

    from src import dashboard_queries
    from src.db_utils import duckdb_connection
    from src.risk_score_coverage import NOT_FETCHED, PENDING

    local_zone = _zone(zone)
    monkeypatch.setattr(
        dashboard_queries, "_loaded_today", functools.partial(REAL_LOADED_TODAY, today=today, zone=local_zone)
    )
    db = _mixed_db(tmp_path, third=None)
    with duckdb_connection(db.db_path) as conn:
        conn.execute("UPDATE _org_load_metadata SET loaded_at = ? WHERE org_id = 'ORG-C'", [stamp])
    tracker_day = stamp.replace(tzinfo=timezone.utc).astimezone(local_zone).date()
    try:
        status, reason = _reason_in_coverage_tool(db, "charlie", loaded_today=tracker_day == today)
        missing = _card_result(db, "org_risk_distribution")["risk_score_missing"]
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert status == (PENDING if expected else NOT_FETCHED)
    assert missing == [{"orgId": "ORG-C", "status": status, "reason": reason}]
    assert f'<p class="inlinenote">charlie: {escape(reason)}.</p>' in risk


MIDNIGHT_LOAD = datetime(2026, 12, 1, 23, 59, 50)
MIDNIGHT_HOOK = datetime(2026, 12, 2, 0, 0, 3)


@pytest.mark.parametrize(
    ("loaded", "fetched", "today"),
    [
        pytest.param(datetime(2026, 11, 30, 9, 0), datetime(2026, 11, 30, 9, 0, 2), date(2026, 12, 1), id="yesterday"),
        pytest.param(MIDNIGHT_LOAD, MIDNIGHT_HOOK, date(2026, 12, 2), id="across midnight"),
    ],
)
def test_a_current_score_from_an_earlier_day_counts_on_the_card_and_in_the_coverage_tool(
    tmp_path, monkeypatch, loaded, fetched, today
):
    """Load on Monday, report on Tuesday: both say 3 of 3, and a current failure keeps its own reason."""
    from src.db_utils import duckdb_connection
    from src.risk_score_coverage import REASONS, build_risk_score_coverage

    _fixed_day(monkeypatch, today)
    orgs = SCORED_ORGS + [("ORG-D", "delta", [10.0])]
    db = _multi_org_db(tmp_path, orgs)
    with duckdb_connection(db.db_path) as conn:
        conn.execute("UPDATE _org_load_metadata SET loaded_at = ?", [loaded])
    for org_id, score in (("ORG-A", 640), ("ORG-B", 910), ("ORG-C", 100)):
        db.record_org_risk_score(org_id, rs.RiskScoreResult(rs.OK, score), fetched_at=fetched)
    db.record_org_risk_score("ORG-D", rs.RiskScoreResult(rs.NOT_ENABLED, None), fetched_at=fetched)
    labels = [label for _, label, _ in orgs]
    tracker_today = [label for label in labels if loaded.date() == today]
    try:
        coverage = build_risk_score_coverage(
            labels,
            tracker_today,
            db.get_org_labels(),
            db.get_org_risk_scores(),
            db.get_org_load_metadata("vulnerabilities"),
            loaded_empty=(),
        )
        risk = _section(_report(db), "org_risk_distribution")
    finally:
        db.close()

    assert tracker_today == []
    assert (coverage.scored, coverage.total) == (3, 4)
    assert [entry.status for entry in coverage.entries] == [rs.OK, rs.OK, rs.OK, rs.NOT_ENABLED]
    assert "Risk score available for 3 of 4 organisations." in risk
    assert f'<p class="inlinenote">delta: {escape(REASONS[rs.NOT_ENABLED])}.</p>' in risk
    assert coverage.entries[3].reason == REASONS[rs.NOT_ENABLED]


def test_a_value_outside_the_fixed_axis_is_drawn_at_its_nearer_end():
    rows = [{"orgId": "low", "score": -50}, {"orgId": "high", "score": 1200}]
    svg = dot_plot(rows, "score", "orgId", {}, _whole_text, domain=(0, 1000))

    assert re.search(r'data-series="low"[^>]*><circle cx="40.00"', svg)
    assert re.search(r'data-series="high"[^>]*><circle cx="960.00"', svg)


def test_an_org_with_assets_only_and_a_current_score_gets_no_score_in_the_comparison(tmp_path):
    from src.db_utils import duckdb_connection

    db = _mixed_db(tmp_path)
    loaded = db.get_org_load_metadata("vulnerabilities")["ORG-A"]
    with duckdb_connection(db.db_path) as conn:
        conn.execute('INSERT INTO assets ("orgId", "assetId", "riskScore") VALUES (?, ?, ?)', ["ORG-Z", "Z1", 5.0])
        conn.execute("INSERT INTO _org_labels VALUES ('ORG-Z', 'zulu', ?)", [loaded])
        conn.execute("INSERT INTO _org_load_metadata VALUES ('vulnerabilities', 'ORG-Z', ?, TRUE)", [loaded])
    db.record_org_risk_score("ORG-Z", rs.RiskScoreResult(rs.OK, 999), fetched_at=loaded + timedelta(seconds=1))
    try:
        rows = _card_result(db, "org_comparison")["results"]["by_org"]
    finally:
        db.close()

    assert {row["orgId"]: row["risk_score"] for row in rows}["ORG-Z"] is None
    assert rows[-1]["orgId"] == "ORG-Z"


@pytest.mark.parametrize("dropped", ["_org_labels", "_org_load_metadata"])
def test_a_score_table_without_its_companion_tables_stays_in_legacy_mode(tmp_path, dropped):
    from src.db_utils import duckdb_connection

    db = _mixed_db(tmp_path)
    with duckdb_connection(db.db_path) as conn:
        conn.execute(f"DROP TABLE {dropped}")
    try:
        results = [_card_result(db, card) for card in ("org_risk_distribution", "org_comparison")]
    finally:
        db.close()

    assert all("risk_score_mode" not in result for result in results)
    assert "mean_risk" in results[0]["results"]["by_org"][0]
