"""Fetch the caller's organisation risk score (0 to 1000) from the export GraphQL service.

When one response carries several GraphQL errors, the status follows this order: not_permitted, then
not_enabled, then unavailable (code RISK_SCORE_UNAVAILABLE), then not_supported, else unavailable.
"""

import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Tuple

import requests

from .graphql_client import GraphQLResponseError, send_graphql_request

logger = logging.getLogger(__name__)

ORG_RISK_SCORE_QUERY = "query { organisationRiskScore }"

OK = "ok"
NO_SCORE = "no_score"
NOT_ENABLED = "not_enabled"
NOT_PERMITTED = "not_permitted"
UNAVAILABLE = "unavailable"
NOT_SUPPORTED = "not_supported"
INVALID = "invalid"
STATUSES = frozenset({OK, NO_SCORE, NOT_ENABLED, NOT_PERMITTED, UNAVAILABLE, NOT_SUPPORTED, INVALID})

MIN_SCORE = 0
MAX_SCORE = 1000

_CODE_STATUS = {
    "NOT_ENTITLED": NOT_PERMITTED,
    "OPA_DENIED": NOT_PERMITTED,
    "UNAUTHENTICATED_REQUEST": NOT_PERMITTED,
    "FEATURE_DISABLED": NOT_ENABLED,
    "RISK_SCORE_UNAVAILABLE": UNAVAILABLE,
    "GRAPHQL_VALIDATION_FAILED": NOT_SUPPORTED,
}
_PRECEDENCE = (NOT_PERMITTED, NOT_ENABLED, UNAVAILABLE, NOT_SUPPORTED)
_REFUSED_KEY_HTTP = frozenset({401, 403})
_BAD_REQUEST_HTTP = 400
_MAX_ERROR_BODY_BYTES = 1_000_000
"""A GraphQL error body is a few kilobytes. A larger 400 body is not parsed."""
# graphql-java marks a query the schema rejects (an older service without the field) this way.
_VALIDATION_CLASSIFICATION = "ValidationError"


@dataclass(frozen=True)
class RiskScoreResult:
    """Outcome of one fetch. Only status ``ok`` carries a score."""

    status: str
    score: Optional[int]


def _error_status(error: Any) -> Optional[str]:
    if not isinstance(error, dict):
        return None
    extensions = error.get("extensions")
    if not isinstance(extensions, dict):
        return None
    code = extensions.get("code")
    if isinstance(code, str) and code in _CODE_STATUS:
        return _CODE_STATUS[code]
    if extensions.get("classification") == _VALIDATION_CLASSIFICATION:
        return NOT_SUPPORTED
    return None


def _errors_status(errors: List[Any]) -> str:
    found = {_error_status(error) for error in errors}
    return next((status for status in _PRECEDENCE if status in found), UNAVAILABLE)


def _data_result(response: Any) -> RiskScoreResult:
    data = response.get("data") if isinstance(response, Mapping) else None
    if not isinstance(data, Mapping) or "organisationRiskScore" not in data:
        return RiskScoreResult(INVALID, None)
    value = data["organisationRiskScore"]
    if value is None:
        return RiskScoreResult(NO_SCORE, None)
    if type(value) is int and MIN_SCORE <= value <= MAX_SCORE:
        return RiskScoreResult(OK, value)
    return RiskScoreResult(INVALID, None)


def _bad_request_status(response: requests.Response) -> str:
    """Spring GraphQL can answer GraphQL errors, a validation error among them, with HTTP 400."""
    if len(response.content) > _MAX_ERROR_BODY_BYTES:
        return UNAVAILABLE
    try:
        body = response.json()
    except ValueError:
        return UNAVAILABLE
    errors = body.get("errors") if isinstance(body, dict) else None
    if not isinstance(errors, list) or not errors or not all(isinstance(error, dict) for error in errors):
        return UNAVAILABLE
    return _errors_status(errors)


def _fetch(config: Mapping[str, Any], timeout: Tuple[float, float]) -> RiskScoreResult:
    try:
        response = send_graphql_request(
            endpoint=config["endpoint"], api_key=config["api_key"], query=ORG_RISK_SCORE_QUERY, timeout=timeout
        )
    except GraphQLResponseError as e:
        if not e.errors:
            return _data_result({"data": e.data})
        return RiskScoreResult(_errors_status(e.errors), None)
    except requests.HTTPError as e:
        status_code = e.response.status_code if e.response is not None else None
        if status_code == _BAD_REQUEST_HTTP:
            return RiskScoreResult(_bad_request_status(e.response), None)
        return RiskScoreResult(NOT_PERMITTED if status_code in _REFUSED_KEY_HTTP else UNAVAILABLE, None)
    except (requests.RequestException, ValueError):
        return RiskScoreResult(UNAVAILABLE, None)
    return _data_result(response)


def fetch_org_risk_score(config: Dict[str, Any], *, timeout: Tuple[float, float] = (5, 10)) -> RiskScoreResult:
    """Fetch the risk score for the organisation that owns ``config["api_key"]``.

    Never raises: every outcome is a status in ``STATUSES``.
    """
    label = config.get("label") or "the configured organisation"
    try:
        result = _fetch(config, timeout)
    except Exception as e:
        # Only the class name: the exception text can carry the response body.
        logger.warning("Organisation risk score for %s: unavailable after %s", label, type(e).__name__)
        return RiskScoreResult(UNAVAILABLE, None)
    log = logger.debug if result.status in (OK, NO_SCORE, NOT_ENABLED, NOT_SUPPORTED) else logger.warning
    log("Organisation risk score for %s: %s", label, result.status)
    return result
