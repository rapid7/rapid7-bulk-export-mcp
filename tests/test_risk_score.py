"""Tests for fetching the organisation risk score from the export GraphQL service."""

import json
import logging

import pytest
import requests
import responses

from src.graphql_client import RegionUnavailableError
from src.risk_score import (
    ORG_RISK_SCORE_QUERY,
    STATUSES,
    RiskScoreResult,
    fetch_org_risk_score,
)

_ENDPOINT = "https://us.api.insight.rapid7.com/export/graphql"
_KEY = "test-key-RECOGNISABLE-1"


def _config(label="northern-retail"):
    return {"label": label, "api_key": _KEY, "region": "us", "endpoint": _ENDPOINT}


def _data(value):
    return {"json": {"data": {"organisationRiskScore": value}}, "status": 200}


def _errors(*errors):
    return {"json": {"errors": list(errors)}, "status": 200}


def _coded(code):
    return {"message": f"Failure {code}", "path": ["organisationRiskScore"], "extensions": {"code": code}}


_INTERNAL = {"message": "Internal Server Error(s) while executing query", "path": ["organisationRiskScore"]}

# graphql-java / Netflix DGS, older service without the field.
_DGS_VALIDATION = {
    "message": "Validation error (FieldUndefined@[organisationRiskScore]) : "
    "Field 'organisationRiskScore' in type 'Query' is undefined",
    "locations": [{"line": 1, "column": 9}],
    "extensions": {"classification": "ValidationError"},
}
_APOLLO_VALIDATION = {
    "message": 'Cannot query field "organisationRiskScore" on type "Query".',
    "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"},
}
# Message text alone never decides a status, even when it reads like a validation error.
_FIELD_UNDEFINED_CLASSIFICATION = {
    "message": "Field 'organisationRiskScore' in type 'Query' is undefined",
    "extensions": {"classification": "FieldUndefined"},
}
_BARE_UNKNOWN = {"message": "Unknown field organisationRiskScore"}
_BARE_NOT_FOUND = {"message": 'Field "organisationRiskScore" not found in type Query'}
_EXECUTION_FAULT = {
    "message": "Exception while fetching data (/organisationRiskScore) : upstream result not found",
    "path": ["organisationRiskScore"],
}
_EXECUTION_FAULT_UNKNOWN_CODE = {
    **_EXECUTION_FAULT,
    "extensions": {"code": "INTERNAL", "classification": "DataFetchingException"},
}


MAPPING_CASES = [
    ("score zero", _data(0), "ok", 0),
    ("score mid", _data(437), "ok", 437),
    ("score max", _data(1000), "ok", 1000),
    ("null score", _data(None), "no_score", None),
    ("feature disabled", _errors(_coded("FEATURE_DISABLED")), "not_enabled", None),
    ("not entitled", _errors(_coded("NOT_ENTITLED")), "not_permitted", None),
    ("opa denied", _errors(_coded("OPA_DENIED")), "not_permitted", None),
    ("unauthenticated", _errors(_coded("UNAUTHENTICATED_REQUEST")), "not_permitted", None),
    ("upstream failed", _errors(_coded("RISK_SCORE_UNAVAILABLE")), "unavailable", None),
    ("internal without extensions", _errors(_INTERNAL), "unavailable", None),
    ("unknown code", _errors(_coded("SOMETHING_NEW")), "unavailable", None),
    ("empty extensions", _errors({"message": "x", "extensions": {}}), "unavailable", None),
    ("dgs validation error", _errors(_DGS_VALIDATION), "not_supported", None),
    ("apollo validation error", _errors(_APOLLO_VALIDATION), "not_supported", None),
    ("FieldUndefined is not a classification", _errors(_FIELD_UNDEFINED_CLASSIFICATION), "unavailable", None),
    ("bare unknown field message", _errors(_BARE_UNKNOWN), "unavailable", None),
    ("bare not found message", _errors(_BARE_NOT_FOUND), "unavailable", None),
    ("execution fault", _errors(_EXECUTION_FAULT), "unavailable", None),
    ("execution fault unknown code", _errors(_EXECUTION_FAULT_UNKNOWN_CODE), "unavailable", None),
    ("code as list", _errors({"message": "x", "extensions": {"code": ["FEATURE_DISABLED"]}}), "unavailable", None),
    ("code as dict", _errors({"message": "x", "extensions": {"code": {"a": 1}}}), "unavailable", None),
    (
        "classification as list",
        _errors({"message": "x", "extensions": {"classification": ["ValidationError"]}}),
        "unavailable",
        None,
    ),
    ("extensions as list", _errors({"message": "x", "extensions": ["FEATURE_DISABLED"]}), "unavailable", None),
    ("extensions as string", _errors({"message": "x", "extensions": "FEATURE_DISABLED"}), "unavailable", None),
    ("errors null", {"json": {"errors": None}, "status": 200}, "unavailable", None),
    ("errors dict", {"json": {"errors": {"message": "x"}}, "status": 200}, "unavailable", None),
    ("errors strings", {"json": {"errors": ["s"]}, "status": 200}, "unavailable", None),
    ("top-level number", {"body": "5", "status": 200, "content_type": "application/json"}, "unavailable", None),
    (
        "top-level string",
        {"body": '"errors"', "status": 200, "content_type": "application/json"},
        "unavailable",
        None,
    ),
    (
        "data with coded error",
        {"json": {"data": {"organisationRiskScore": 500}, "errors": [_coded("FEATURE_DISABLED")]}, "status": 200},
        "not_enabled",
        None,
    ),
    (
        "empty errors with null score",
        {"json": {"errors": [], "data": {"organisationRiskScore": None}}, "status": 200},
        "no_score",
        None,
    ),
    ("empty errors with score", {"json": {"errors": [], "data": {"organisationRiskScore": 7}}, "status": 200}, "ok", 7),
    ("http 401", {"json": {"error": "no"}, "status": 401}, "not_permitted", None),
    ("http 403", {"json": {"error": "no"}, "status": 403}, "not_permitted", None),
    ("http 400", {"json": {"error": "bad"}, "status": 400}, "unavailable", None),
    ("http 404", {"json": {"error": "gone"}, "status": 404}, "unavailable", None),
    ("http 429", {"json": {"error": "slow"}, "status": 429}, "unavailable", None),
    ("http 500", {"json": {"error": "boom"}, "status": 500}, "unavailable", None),
    ("http 501", {"json": {"error": "boom"}, "status": 501}, "unavailable", None),
    ("gateway 502", {"json": {}, "status": 502}, "unavailable", None),
    ("gateway 503", {"json": {}, "status": 503}, "unavailable", None),
    ("gateway 504", {"json": {}, "status": 504}, "unavailable", None),
    ("not json", {"body": "<html>oops</html>", "status": 200}, "unavailable", None),
    ("bool true", _data(True), "invalid", None),
    ("bool false", _data(False), "invalid", None),
    ("float", _data(12.5), "invalid", None),
    ("whole float", _data(12.0), "invalid", None),
    ("numeric string", _data("12"), "invalid", None),
    ("negative", _data(-1), "invalid", None),
    ("above range", _data(1001), "invalid", None),
    ("list", _data([1]), "invalid", None),
    ("missing field", {"json": {"data": {}}, "status": 200}, "invalid", None),
    ("null data", {"json": {"data": None}, "status": 200}, "invalid", None),
    ("no data key", {"json": {}, "status": 200}, "invalid", None),
]


@pytest.mark.parametrize("response, status, score", [c[1:] for c in MAPPING_CASES], ids=[c[0] for c in MAPPING_CASES])
@responses.activate
def test_mapping(response, status, score):
    responses.add(responses.POST, _ENDPOINT, **response)

    result = fetch_org_risk_score(_config())

    assert result == RiskScoreResult(status=status, score=score)
    assert result.status in STATUSES


NETWORK_CASES = [
    ("timeout", requests.exceptions.ReadTimeout("read timed out")),
    ("connect timeout", requests.exceptions.ConnectTimeout("connect timed out")),
    ("connection error", requests.exceptions.ConnectionError("refused")),
    ("generic request exception", requests.exceptions.RequestException("odd")),
]


@pytest.mark.parametrize("exc", [c[1] for c in NETWORK_CASES], ids=[c[0] for c in NETWORK_CASES])
@responses.activate
def test_network_failures_give_unavailable_and_never_raise(exc):
    responses.add(responses.POST, _ENDPOINT, body=exc)

    result = fetch_org_risk_score(_config())

    assert result == RiskScoreResult(status="unavailable", score=None)


@pytest.mark.parametrize(
    "exc",
    [RegionUnavailableError("us did not respond in time"), RegionUnavailableError("us answered HTTP 401")],
    ids=["region timeout", "region error naming 401"],
)
def test_region_unavailable_stays_unavailable(exc, monkeypatch):
    import src.risk_score as risk_score

    def fake_send(*args, **kwargs):
        raise exc

    monkeypatch.setattr(risk_score, "send_graphql_request", fake_send)

    assert fetch_org_risk_score(_config()) == RiskScoreResult(status="unavailable", score=None)


PRECEDENCE_CASES = [
    ("permitted beats enabled", [_coded("FEATURE_DISABLED"), _coded("OPA_DENIED")], "not_permitted"),
    ("enabled beats unavailable", [_coded("RISK_SCORE_UNAVAILABLE"), _coded("FEATURE_DISABLED")], "not_enabled"),
    ("enabled beats internal", [_INTERNAL, _coded("FEATURE_DISABLED")], "not_enabled"),
    (
        "permitted beats everything",
        [_INTERNAL, _coded("RISK_SCORE_UNAVAILABLE"), _coded("NOT_ENTITLED")],
        "not_permitted",
    ),
    ("unavailable beats unknown", [_coded("SOMETHING_NEW"), _coded("RISK_SCORE_UNAVAILABLE")], "unavailable"),
    ("none recognised", [_coded("SOMETHING_NEW"), _coded("OTHER_NEW")], "unavailable"),
    ("validation beats unknown", [_coded("SOMETHING_NEW"), _DGS_VALIDATION], "not_supported"),
    ("unavailable beats validation", [_DGS_VALIDATION, _coded("RISK_SCORE_UNAVAILABLE")], "unavailable"),
    ("enabled beats validation", [_DGS_VALIDATION, _coded("FEATURE_DISABLED")], "not_enabled"),
    ("permitted beats validation", [_APOLLO_VALIDATION, _coded("NOT_ENTITLED")], "not_permitted"),
]


@pytest.mark.parametrize("errors, status", [c[1:] for c in PRECEDENCE_CASES], ids=[c[0] for c in PRECEDENCE_CASES])
@responses.activate
def test_several_errors_precedence(errors, status):
    responses.add(responses.POST, _ENDPOINT, **_errors(*errors))

    assert fetch_org_risk_score(_config()) == RiskScoreResult(status=status, score=None)


@responses.activate
def test_sends_the_query_with_the_org_key_and_timeout(monkeypatch):
    import src.graphql_client as client

    seen = {}
    real_post = client.requests.post

    def spy(*args, **kwargs):
        seen["timeout"] = kwargs.get("timeout")
        return real_post(*args, **kwargs)

    monkeypatch.setattr(client.requests, "post", spy)
    responses.add(responses.POST, _ENDPOINT, **_data(5))

    fetch_org_risk_score(_config(), timeout=(3, 7))

    call = responses.calls[0]
    assert json.loads(call.request.body) == {"query": ORG_RISK_SCORE_QUERY}
    assert call.request.headers["X-Api-Key"] == _KEY
    assert seen["timeout"] == (3, 7)


def test_default_timeout_is_five_and_ten(monkeypatch):
    import src.risk_score as risk_score

    seen = {}

    def fake_send(endpoint, api_key, query, variables=None, timeout=None):
        seen["timeout"] = timeout
        return {"data": {"organisationRiskScore": 1}}

    monkeypatch.setattr(risk_score, "send_graphql_request", fake_send)

    fetch_org_risk_score(_config())

    assert seen["timeout"] == (5, 10)


def test_query_constant():
    assert ORG_RISK_SCORE_QUERY == "query { organisationRiskScore }"


def test_statuses():
    assert STATUSES == frozenset(
        {"ok", "no_score", "not_enabled", "not_permitted", "unavailable", "not_supported", "invalid"}
    )


def test_result_is_frozen():
    result = RiskScoreResult(status="ok", score=1)
    with pytest.raises(AttributeError):
        result.score = 2  # type: ignore[misc]


_ALL_RESPONSES = [c[1] for c in MAPPING_CASES]


@pytest.mark.parametrize("response", _ALL_RESPONSES, ids=[c[0] for c in MAPPING_CASES])
@responses.activate
def test_key_never_in_result_or_logs(response, caplog):
    caplog.set_level(logging.DEBUG)
    responses.add(responses.POST, _ENDPOINT, **response)

    result = fetch_org_risk_score(_config())

    assert _KEY not in repr(result)
    assert _KEY not in caplog.text
    risk_records = [r for r in caplog.records if r.name == "src.risk_score"]
    assert len(risk_records) <= 1
    for record in risk_records:
        assert record.levelno in (logging.DEBUG, logging.WARNING)


@responses.activate
def test_log_line_has_status_and_label_but_not_error_body(caplog):
    caplog.set_level(logging.DEBUG)
    secret_body = {"message": "detail-that-must-not-be-logged", "extensions": {"code": "FEATURE_DISABLED"}}
    responses.add(responses.POST, _ENDPOINT, **_errors(secret_body))

    fetch_org_risk_score(_config(label="payments"))

    risk_records = [r for r in caplog.records if r.name == "src.risk_score"]
    assert len(risk_records) == 1
    message = risk_records[0].getMessage()
    assert "not_enabled" in message
    assert "payments" in message
    assert "detail-that-must-not-be-logged" not in caplog.text


@responses.activate
def test_single_org_config_without_label(caplog):
    caplog.set_level(logging.DEBUG)
    responses.add(responses.POST, _ENDPOINT, **_data(10))
    config = {"api_key": _KEY, "region": "us", "endpoint": _ENDPOINT}

    assert fetch_org_risk_score(config) == RiskScoreResult(status="ok", score=10)
    assert _KEY not in caplog.text


LEVEL_CASES = [
    ("ok", _data(5), logging.DEBUG),
    ("no_score", _data(None), logging.DEBUG),
    ("not_enabled", _errors(_coded("FEATURE_DISABLED")), logging.DEBUG),
    ("not_supported", _errors(_DGS_VALIDATION), logging.DEBUG),
    ("not_permitted", _errors(_coded("OPA_DENIED")), logging.WARNING),
    ("unavailable", _errors(_coded("RISK_SCORE_UNAVAILABLE")), logging.WARNING),
    ("invalid", _data(-1), logging.WARNING),
]


@pytest.mark.parametrize("status, response, level", LEVEL_CASES, ids=[c[0] for c in LEVEL_CASES])
@responses.activate
def test_log_level_per_status(status, response, level, caplog):
    caplog.set_level(logging.DEBUG)
    responses.add(responses.POST, _ENDPOINT, **response)

    assert fetch_org_risk_score(_config()).status == status
    records = [r for r in caplog.records if r.name == "src.risk_score"]
    assert [r.levelno for r in records] == [level]


@responses.activate
def test_very_long_message_is_mapped_and_not_logged(caplog):
    caplog.set_level(logging.DEBUG)
    long_message = "z" * 100_000
    responses.add(
        responses.POST, _ENDPOINT, **_errors({"message": long_message, "extensions": {"code": "FEATURE_DISABLED"}})
    )

    assert fetch_org_risk_score(_config()) == RiskScoreResult(status="not_enabled", score=None)
    assert "z" * 100 not in caplog.text


def test_unexpected_exception_gives_unavailable_and_logs_only_class_name(monkeypatch, caplog):
    import src.risk_score as risk_score

    def fake_send(*args, **kwargs):
        raise KeyError(f"leaked {_KEY} secret-body-text")

    monkeypatch.setattr(risk_score, "send_graphql_request", fake_send)
    caplog.set_level(logging.DEBUG)

    assert fetch_org_risk_score(_config(label="payments")) == RiskScoreResult(status="unavailable", score=None)
    records = [r for r in caplog.records if r.name == "src.risk_score"]
    assert [r.levelno for r in records] == [logging.WARNING]
    message = records[0].getMessage()
    assert "payments" in message
    assert "KeyError" in message
    assert _KEY not in caplog.text
    assert "secret-body-text" not in caplog.text
    assert records[0].exc_info is None


def test_unexpected_exception_while_parsing_errors_is_guarded(monkeypatch):
    import src.risk_score as risk_score
    from src.graphql_client import GraphQLResponseError

    def fake_send(*args, **kwargs):
        raise GraphQLResponseError("GraphQL errors: x", [{"message": "x"}])

    def broken_status(errors):
        raise AttributeError("boom")

    monkeypatch.setattr(risk_score, "send_graphql_request", fake_send)
    monkeypatch.setattr(risk_score, "_errors_status", broken_status)

    assert fetch_org_risk_score(_config()) == RiskScoreResult(status="unavailable", score=None)


BAD_REQUEST_CASES = [
    ("400 dgs validation error", {"json": {"errors": [_DGS_VALIDATION]}, "status": 400}, "not_supported"),
    ("400 apollo validation error", {"json": {"errors": [_APOLLO_VALIDATION]}, "status": 400}, "not_supported"),
    ("400 feature disabled", {"json": {"errors": [_coded("FEATURE_DISABLED")]}, "status": 400}, "not_enabled"),
    (
        "400 keeps the precedence",
        {"json": {"errors": [_coded("FEATURE_DISABLED"), _coded("NOT_ENTITLED")]}, "status": 400},
        "not_permitted",
    ),
    ("400 html body", {"body": "<html>bad request</html>", "status": 400}, "unavailable"),
    ("400 errors not a list", {"json": {"errors": {"message": "x"}}, "status": 400}, "unavailable"),
    ("400 empty errors", {"json": {"errors": []}, "status": 400}, "unavailable"),
    ("400 json array", {"json": [_DGS_VALIDATION], "status": 400}, "unavailable"),
    ("404 with graphql errors", {"json": {"errors": [_DGS_VALIDATION]}, "status": 404}, "unavailable"),
    ("401 with graphql errors", {"json": {"errors": [_DGS_VALIDATION]}, "status": 401}, "not_permitted"),
]


@pytest.mark.parametrize(
    ("response", "status"), [c[1:] for c in BAD_REQUEST_CASES], ids=[c[0] for c in BAD_REQUEST_CASES]
)
@responses.activate
def test_an_http_400_with_graphql_errors_maps_like_a_200(response, status):
    """Spring GraphQL can answer a validation error with HTTP 400, so an older service still reads not_supported."""
    responses.add(responses.POST, _ENDPOINT, **response)

    assert fetch_org_risk_score(_config()) == RiskScoreResult(status=status, score=None)


@responses.activate
def test_a_huge_400_body_is_not_parsed_or_logged(caplog):
    caplog.set_level(logging.DEBUG)
    huge = json.dumps({"errors": [{"message": "q" * 5_000_000, "extensions": {"code": "FEATURE_DISABLED"}}]})
    responses.add(responses.POST, _ENDPOINT, body=huge, status=400, content_type="application/json")

    assert fetch_org_risk_score(_config()) == RiskScoreResult(status="unavailable", score=None)
    assert "q" * 100 not in caplog.text


@pytest.mark.parametrize(
    "code", [["FEATURE_DISABLED"], {"code": "FEATURE_DISABLED"}, 7, None], ids=["list", "dict", "int", "none"]
)
def test_a_code_that_is_not_a_string_maps_to_no_status_without_raising(code):
    from src.risk_score import UNAVAILABLE, _errors_status

    assert _errors_status([{"message": "x", "extensions": {"code": code}}]) == UNAVAILABLE


def test_an_http_error_without_a_response_gives_unavailable_without_raising(monkeypatch):
    import src.risk_score as risk_score

    def fake_send(*args, **kwargs):
        raise requests.HTTPError("no response", response=None)

    monkeypatch.setattr(risk_score, "send_graphql_request", fake_send)

    assert risk_score._fetch(_config(), (5, 10)) == RiskScoreResult(status="unavailable", score=None)
