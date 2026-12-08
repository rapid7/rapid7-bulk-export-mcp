"""Which configured organisations have a risk score, and why the others do not."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from . import risk_score as rs
from .duckdb_loader import OrgRiskScoreRow, VulnerabilityDatabase

PENDING = "pending"
"""Data loaded today but no stored attempt yet: the hook stores it seconds after the load."""
NOT_FETCHED = "not_fetched"
NOT_RECORDED = "not_recorded"
"""Data loaded, but the label names no org ID or several, so the hook stored nothing."""
LOADED_EMPTY = "loaded_empty"
"""Loaded with no findings today, which the hook does not fetch for, and no current row."""
EMPTY_EXPORT = "empty_export"
"""Today's export was empty, so the org's rows and any score are from an earlier load."""
STALE = "stale"
"""The stored attempt predates the org's loaded data: that load's store step failed or was skipped."""

VULNERABILITIES_TABLE = "vulnerabilities"

REASONS = {
    rs.NO_SCORE: "no score available from the platform",
    rs.NOT_ENABLED: "not enabled for this organisation",
    rs.NOT_PERMITTED: "refused: check the key and the region",
    rs.UNAVAILABLE: "service unavailable, try again later",
    rs.NOT_SUPPORTED: "this region's service does not offer it yet",
    rs.INVALID: "the service sent a value that could not be used",
    PENDING: "not fetched yet, check again in a moment",
    NOT_FETCHED: "no data loaded today, so no score was fetched",
    NOT_RECORDED: "no score recorded for this label, see the server log",
    STALE: "the stored score is older than the loaded data, reload this organisation's data to fetch it again",
    LOADED_EMPTY: "loaded with no findings, so no score was fetched",
    EMPTY_EXPORT: "the export was empty today, so no score was fetched and its figures are from the earlier load",
}

COMPARE_WARNING = "Do not compare scores across organisations until every organisation has one."


@dataclass(frozen=True)
class OrgRiskScoreEntry:
    """Only status ``ok`` carries a score, and only the other statuses carry a reason."""

    label: str
    status: str
    reason: Optional[str]
    score: Optional[int] = None


@dataclass(frozen=True)
class RiskScoreCoverage:
    scored: int
    total: int
    entries: Tuple[OrgRiskScoreEntry, ...]


def is_current_risk_score(row: OrgRiskScoreRow, loaded_at: Optional[datetime]) -> bool:
    """A row is current when fetched at or after its org's vulnerability load, both naive UTC.

    The hook fetches after the load, so an older row is left from an earlier load.
    """
    return loaded_at is not None and row.fetched_at >= loaded_at


def current_org_risk_scores(database: VulnerabilityDatabase) -> Dict[str, OrgRiskScoreRow]:
    """The Python oracle that tests hold the SQL current-score rule to. Orphans are not dropped here."""
    loaded_at = database.get_org_load_metadata(VULNERABILITIES_TABLE)
    return {
        org_id: row
        for org_id, row in database.get_org_risk_scores().items()
        if is_current_risk_score(row, loaded_at.get(org_id))
    }


def _entry(
    label: str,
    loaded_today: bool,
    loaded_empty: bool,
    org_ids: List[str],
    rows: Mapping[str, OrgRiskScoreRow],
    loaded_at: Mapping[str, datetime],
):
    org_id = org_ids[0] if len(org_ids) == 1 else None
    row = rows.get(org_id) if org_id is not None else None
    current = row is not None and is_current_risk_score(row, loaded_at.get(org_id))
    # A current row describes the loaded data whatever day it loaded on, as the report card plots it.
    if current:
        return _stored_entry(label, row)
    if loaded_empty:
        status = EMPTY_EXPORT if any(org in loaded_at for org in org_ids) else LOADED_EMPTY
        return OrgRiskScoreEntry(label, status, REASONS[status])
    if not loaded_today:
        return OrgRiskScoreEntry(label, NOT_FETCHED, REASONS[NOT_FETCHED])
    if org_id is None:
        return OrgRiskScoreEntry(label, NOT_RECORDED, REASONS[NOT_RECORDED])
    if row is None:
        return OrgRiskScoreEntry(label, PENDING, REASONS[PENDING])
    return OrgRiskScoreEntry(label, STALE, REASONS[STALE])


def _stored_entry(label: str, row: OrgRiskScoreRow) -> OrgRiskScoreEntry:
    if row.status == rs.OK:
        score = row.risk_score
        if type(score) is int and rs.MIN_SCORE <= score <= rs.MAX_SCORE:
            return OrgRiskScoreEntry(label, rs.OK, None, score)
        return OrgRiskScoreEntry(label, rs.INVALID, REASONS[rs.INVALID])
    status = row.status if row.status in rs.STATUSES else rs.INVALID
    return OrgRiskScoreEntry(label, status, REASONS[status])


def build_risk_score_coverage(
    configured: Iterable[str],
    loaded_today: Iterable[str],
    labels_by_org_id: Mapping[str, str],
    rows_by_org_id: Mapping[str, OrgRiskScoreRow],
    loaded_at_by_org_id: Mapping[str, datetime],
    *,
    loaded_empty: Iterable[str],
) -> RiskScoreCoverage:
    """One entry per configured organisation, in configured order, joined through the labels.

    A stored row whose org ID no current label names is an orphan and is ignored. Pass every stored
    row, not only current ones, so a stale row reads as stale rather than pending.
    """
    configured = list(configured)
    loaded = set(loaded_today)
    empty = set(loaded_empty)
    org_ids: Dict[str, List[str]] = {}
    for org_id, label in labels_by_org_id.items():
        org_ids.setdefault(label, []).append(org_id)
    entries = tuple(
        _entry(label, label in loaded, label in empty, org_ids.get(label, []), rows_by_org_id, loaded_at_by_org_id)
        for label in configured
    )
    scored = sum(1 for entry in entries if entry.status == rs.OK)
    return RiskScoreCoverage(scored=scored, total=len(configured), entries=entries)


def earlier_loads(
    empty_labels: Iterable[str], labels_by_org_id: Mapping[str, str], loaded_at_by_org_id: Mapping[str, Any]
) -> Dict[str, Any]:
    """Each label whose export was empty today but whose org has rows from an earlier load, with that load time.

    An empty export names no org and deletes nothing, so the label keeps its org and the org keeps its
    rows and its earlier load time. A label with no such org keeps the "loaded with no findings" wording.
    """
    empty = set(empty_labels)
    found: Dict[str, Any] = {}
    for org_id, label in labels_by_org_id.items():
        when = loaded_at_by_org_id.get(org_id)
        if label in empty and when is not None:
            found[label] = max(found[label], when) if label in found else when
    return {label: found[label] for label in sorted(found)}


def empty_export_lines(
    empty_labels: Iterable[str], labels_by_org_id: Mapping[str, str], loaded_at_by_org_id: Mapping[str, datetime]
) -> List[str]:
    """The coverage lines for organisations whose export was empty today."""
    empty_labels = list(empty_labels)
    earlier = earlier_loads(empty_labels, labels_by_org_id, loaded_at_by_org_id)
    lines = []
    no_findings = [label for label in empty_labels if label not in earlier]
    if no_findings:
        lines.append(f"Loaded with no findings: {', '.join(no_findings)}.")
    for label, when in earlier.items():
        lines.append(
            f"The export for {label} was empty today, so its figures are from the earlier load on "
            f"{when:%Y-%m-%d %H:%M} UTC. Portfolio totals include those earlier figures."
        )
    return lines


def risk_score_lines(coverage: RiskScoreCoverage) -> List[str]:
    """The N of M line, one indented line per organisation, and the comparison warning when mixed."""
    lines = [f"Risk score available for {coverage.scored} of {coverage.total} organisations."]
    for entry in coverage.entries:
        detail = f"score {entry.score}" if entry.status == rs.OK else entry.reason
        lines.append(f"  - {entry.label}: {detail}")
    if 0 < coverage.scored < coverage.total:
        lines.append(COMPARE_WARNING)
    return lines
