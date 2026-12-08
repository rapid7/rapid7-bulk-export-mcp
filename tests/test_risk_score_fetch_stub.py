"""No test reaches the risk score service through the default wiring unless it asks to."""

import time

from src import mcp_server
from src import risk_score as rs
from tests import test_multi_org_e2e
from tests.test_multi_org_e2e import _load_one_org

platform = test_multi_org_e2e.platform


def test_an_orchestrated_load_makes_no_risk_score_request(platform, monkeypatch):
    requests_made = []
    monkeypatch.setattr(rs, "send_graphql_request", lambda **kwargs: requests_made.append(kwargs) or {})

    _load_one_org("japan")
    deadline = time.time() + 30
    scores = {}
    while time.time() < deadline and "ORG-JP" not in scores:
        with mcp_server._db_lock:
            scores = mcp_server.db.get_org_risk_scores()
        time.sleep(0.1)

    assert requests_made == []
    assert scores["ORG-JP"].status == rs.NOT_ENABLED
