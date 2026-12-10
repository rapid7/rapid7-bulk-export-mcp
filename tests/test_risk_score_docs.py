"""The skill and the tool text must describe the stored organisation risk score, not deny it exists."""

import re
from pathlib import Path

import anyio
import pytest

from src import mcp_server
from src.risk_score_coverage import REASONS

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "plugins" / "rapid7-bulk-export" / "skills" / "rapid7-bulk-export" / "SKILL.md"
AGENTS = ROOT / "AGENTS.md"
QUALIFIER = "no organization has a current score"


def _flat(text):
    return " ".join(text.split())


def _normal(text):
    """Lower case, one space, US spelling, so harmless rewording does not break a check."""
    return re.sub(r"organis", "organiz", _flat(text).lower())


def _served_tool(name):
    tools = anyio.run(mcp_server.mcp._local_provider._list_tools)
    return {tool.name: tool for tool in tools}[name]


def _tool(name):
    return _served_tool(name).description


def _card_argument():
    """The card list sits in the docstring's Args, which the server serves as the argument's description."""
    return _served_tool("get_rapid7_dashboard_card").parameters["properties"]["card"]["description"]


def _skill():
    return SKILL.read_text(encoding="utf-8")


SOURCES = [
    pytest.param(lambda: mcp_server.UNSUPPORTED_AGGREGATIONS_WARNING, id="report command"),
    pytest.param(lambda: _tool("query_rapid7"), id="query_rapid7"),
    pytest.param(_card_argument, id="dashboard card"),
    pytest.param(lambda: _tool("generate_rapid7_dashboard_report"), id="report tool"),
    pytest.param(lambda: _tool("get_rapid7_org_coverage"), id="coverage tool"),
    pytest.param(_skill, id="skill"),
]


@pytest.mark.parametrize("source", SOURCES)
def test_no_place_still_lists_the_score_as_missing(source):
    text = _normal(source())

    assert "a 0 to 1000 organization risk score, trends" not in text
    assert "**a 0 to 1000 organization risk score.** `assets.riskscore` is per asset" not in text


def _sentences(text):
    return re.split(r"(?<=\.)\s", _normal(text))


@pytest.mark.parametrize("source", SOURCES)
def test_no_0_to_1000_appears_only_with_its_qualifier(source):
    """A sentence that denies the score exists is true only in legacy mode, so it must say so."""
    for sentence in _sentences(source()):
        if "no 0 to 1000" in sentence:
            assert QUALIFIER in sentence and "stand-in" in sentence, sentence


def _legacy_definition():
    from src.dashboard_queries import ORG_RISK_DISTRIBUTION

    return ORG_RISK_DISTRIBUTION.definition


def test_the_denial_check_has_a_sentence_to_check():
    """The legacy card definition denies the score, so the qualifier rule above is never vacuous everywhere."""
    texts = [param.values[0]() for param in SOURCES] + [_legacy_definition()]

    assert sum("no 0 to 1000" in sentence for text in texts for sentence in _sentences(text)) >= 1


def test_the_card_denies_the_score_only_in_legacy_mode(tmp_path):
    from src import risk_score as rs
    from src.dashboard_queries import run_card
    from tests.test_dashboard_risk_score import AS_OF, SCORED_ORGS, _multi_org_db, _store

    for name in ("legacy", "score"):
        (tmp_path / name).mkdir()
    legacy_db = _multi_org_db(tmp_path / "legacy", SCORED_ORGS)
    score_db = _multi_org_db(tmp_path / "score", SCORED_ORGS)
    _store(score_db, "ORG-A", rs.OK, 640)
    try:
        legacy = _normal(run_card(legacy_db, "org_risk_distribution", as_of=AS_OF)["definition"])
        scored = _normal(run_card(score_db, "org_risk_distribution", as_of=AS_OF)["definition"])
    finally:
        legacy_db.close()
        score_db.close()

    assert legacy == _normal(_legacy_definition())
    assert "no 0 to 1000" in legacy
    for denial in ("no 0 to 1000", "stand-in", "stand in", "stands in"):
        assert denial not in scored, denial


@pytest.mark.parametrize("source", SOURCES[:2])
def test_the_tool_text_points_to_the_stored_score_and_forbids_deriving_it(source):
    text = _normal(source())

    assert "get_rapid7_org_coverage()" in text
    assert re.search(r"never (compute|derive|estimate)\w* it from assets\.riskscore", text)


@pytest.mark.parametrize("source", [SOURCES[2], SOURCES[3], SOURCES[5]])
def test_the_mean_asset_stand_in_is_qualified(source):
    text = _normal(source())

    assert "stand-in" in text
    assert f"only when {QUALIFIER}" in text


@pytest.mark.parametrize("source", [SOURCES[3], SOURCES[5]])
def test_the_comparison_sorts_an_unscored_organization_last(source):
    assert re.search(r"comparison (table|card)[^.]*sorts[^.]*last", _normal(source()))


def test_the_coverage_tool_names_its_risk_score_line():
    assert "Risk score available for N of M organisations." in _flat(_tool("get_rapid7_org_coverage"))


@pytest.mark.parametrize(
    "pattern",
    [
        r"organization api key always can",
        r"platform administrator",
        r"fetched at or after",
        r"single-organization (setup|mode)[^.]*does not fetch",
        r"never compute or estimate an organization risk score from asset scores",
        r"call `get_rapid7_org_coverage\(\)` first",
        r"service owners must enable",
        r"never compare scores across organizations until every organization has one",
        r"`org-risk-score`",
        r"do not offer a substitute",
    ],
)
def test_the_skill_gives_the_risk_score_facts_and_rules(pattern):
    assert re.search(pattern, _normal(_skill())), pattern


def test_the_skill_quotes_every_coverage_reason_exactly():
    skill = _flat(_skill())

    for reason in REASONS.values():
        assert f'"{reason}"' in skill, reason


def test_agents_md_documents_the_risk_score_code():
    agents = AGENTS.read_text(encoding="utf-8")

    for name in ("_org_risk_score", "src/risk_score.py", "src/risk_score_coverage.py", "tests/conftest.py"):
        assert name in agents, name
