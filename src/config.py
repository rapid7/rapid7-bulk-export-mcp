"""Configuration module for Rapid7 Vulnerability Export.

This module handles loading and validating configuration from environment variables.
"""

import json
import os
import platform
import subprocess  # nosec B404
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import keystore

USER_AGENT = "r7:bulk-export-mcp"


# Region to endpoint mapping as specified in the design document
REGION_ENDPOINTS = {
    "us": "https://us.api.insight.rapid7.com/export/graphql",
    "us2": "https://us2.api.insight.rapid7.com/export/graphql",
    "us3": "https://us3.api.insight.rapid7.com/export/graphql",
    "eu": "https://eu.api.insight.rapid7.com/export/graphql",
    "ca": "https://ca.api.insight.rapid7.com/export/graphql",
    "au": "https://au.api.insight.rapid7.com/export/graphql",
    "ap": "https://ap.api.insight.rapid7.com/export/graphql",
    "me1": "https://me1.api.insight.rapid7.com/export/graphql",
    "aps2": "https://aps2.api.insight.rapid7.com/export/graphql",
}


def _get_key_from_keychain(service_name: str) -> Optional[str]:
    """Retrieve a password from the operating system's key store.

    On macOS, uses the `security find-generic-password` command to look up a stored
    credential by service name. On Windows and Linux, reads the same name through keyring.

    Args:
        service_name: The service name used when storing the credential.

    Returns:
        The password string if found, None otherwise.
    """
    if platform.system() != "Darwin":
        # Windows Credential Manager and the Linux Secret Service, through keyring. macOS
        # keeps the security lookup below, which also finds keys stored under any account.
        return None if keystore.is_macos_keychain() else keystore.read(service_name)

    try:
        result = subprocess.run(  # nosec B603 B607
            ["security", "find-generic-password", "-s", service_name, "-w"],
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        value = result.stdout.strip()
        return value if value else None
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError):
        return None


def _resolve_api_key() -> Optional[str]:
    """Resolve the Rapid7 API key from the environment, then the Keychain.

    Single source of truth for where the key comes from, so the presence check
    and the loader cannot drift apart on precedence. Returns None when neither
    source has it, rather than raising, so callers can distinguish "absent" from
    "invalid" without catching an exception.
    """
    api_key = os.environ.get("RAPID7_API_KEY", "")
    unfilled = api_key.strip().startswith("${") or not api_key.strip()
    if unfilled:
        api_key = _get_key_from_keychain("RAPID7_API_KEY")
    return api_key or None


def key_configured() -> bool:
    """Report whether a Rapid7 API key is available, without exposing it.

    Lets the network-facing replica decide, at request time, that it holds no
    credential and refuse the write tools deliberately — the separation control
    from R8 — instead of letting an unconfigured key surface as an obscure error
    deep in the API client. Deliberately returns only a boolean so a caller can
    gate behaviour without ever handling the value.
    """
    return _resolve_api_key() is not None


def _known_secrets() -> List[str]:
    """Every API key this server can resolve: the single-org key and each org's key_ref.

    Each lookup fails on its own, so one missing key or a broken orgs file never stops
    the others from being found.
    """
    found: List[str] = []
    try:
        single = _resolve_api_key()
        if single:
            found.append(single)
    except Exception:  # nosec B110 - a failed lookup means nothing to redact for that key
        pass
    try:
        entries = _read_org_entries() or []
    except Exception:
        entries = []
    for entry in entries:
        key_ref = entry.get("key_ref") if isinstance(entry, dict) else None
        if not isinstance(key_ref, str) or not key_ref.strip():
            continue
        try:
            value = _resolve_secret(key_ref)
        except Exception:  # nosec B112 - a failed lookup means nothing to redact for that key
            continue
        if value:
            found.append(value)
    return found


def redact_secret(text: str) -> str:
    """Replace every API key the server can resolve with a fixed placeholder.

    Tool error paths return ``str(e)`` to the model and the transcript, and an
    exception can carry request material that includes a credential. In multi-org
    mode that credential is an org's key from its key_ref, not RAPID7_API_KEY, so
    every org's key is scrubbed too. A failed lookup must never turn scrubbing into
    a crash on the path where a string leaves the process, so it only means there is
    nothing to redact for that key.
    """
    for secret in sorted(set(_known_secrets()), key=len, reverse=True):
        text = text.replace(secret, "***REDACTED***")
    return text


def load_config() -> Dict[str, str]:
    """Load and validate configuration from environment variables.

    Reads the RAPID7_API_KEY and RAPID7_REGION environment variables,
    validates them, and constructs the appropriate API endpoint URL.

    On macOS, if RAPID7_API_KEY is not found in the environment, falls back
    to reading from the macOS Keychain. This is a local-development convenience
    only — it is irrelevant in a container and is not a deployment mechanism.
    In a hosted deployment the key is delivered from a managed secret store to
    the refresh job alone. Store it locally with:

        security add-generic-password -s RAPID7_API_KEY -a rapid7 -w <your-key>

    Returns:
        dict: Configuration dictionary containing:
            - api_key (str): The API key for authentication
            - region (str): The region identifier
            - endpoint (str): The full API endpoint URL

    Raises:
        ValueError: If RAPID7_API_KEY is not set
        ValueError: If RAPID7_REGION is not set
        ValueError: If region is not in the valid list
    """
    # Resolve the key from the environment, falling back to the macOS Keychain.
    api_key = _resolve_api_key()

    if not api_key:
        raise ValueError(
            "RAPID7_API_KEY not found. Set the environment variable or, on macOS, "
            "store it in Keychain: "
            "security add-generic-password -s RAPID7_API_KEY -a rapid7 -w <your-key>"
        )

    # Read region from environment (default to 'us')
    region = os.environ.get("RAPID7_REGION", "us")

    # Validate region and get endpoint
    if region not in REGION_ENDPOINTS:
        valid_regions = ", ".join(sorted(REGION_ENDPOINTS.keys()))
        raise ValueError(f"Invalid region: {region}. Valid regions are: {valid_regions}")

    endpoint = REGION_ENDPOINTS[region]

    return {
        "api_key": api_key,
        "region": region,
        "endpoint": endpoint,
    }


ORGS_FILE_ENV = "RAPID7_ORGS_FILE"


def _resolve_secret(key_ref: str) -> Optional[str]:
    """Resolve a named credential from the environment, then the macOS Keychain."""
    return os.environ.get(key_ref) or _get_key_from_keychain(key_ref)


def _validate_org_entry(entry: Any, index: int) -> None:
    """Validate one org entry from the orgs file."""
    if not isinstance(entry, dict):
        raise ValueError(f"orgs[{index}] must be an object")
    if "api_key" in entry:
        raise ValueError(
            f"orgs[{index}] contains an inline api_key. Keys must not be written to this file. "
            f"Use key_ref to name an environment variable or Keychain entry instead."
        )
    for field in ("label", "key_ref"):
        value = entry.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"orgs[{index}] is missing a non-empty '{field}'")


def default_orgs_file() -> Path:
    """The orgs file in the data folder that the server and rapid7-orgs share."""
    return (
        Path(os.environ.get("DATA_DIR") or os.environ.get("PLUGIN_DATA") or "~/.rapid7_mcp").expanduser() / "orgs.json"
    )


def orgs_file_path() -> Optional[str]:
    """The orgs file in use: the one RAPID7_ORGS_FILE names, else the default when it exists.

    Claude Desktop passes an empty value, or its placeholder, for an unfilled setting, so
    either one counts as unset.
    """
    named = os.environ.get(ORGS_FILE_ENV, "").strip()
    if named and not named.startswith("${"):
        return named
    default = default_orgs_file()
    return str(default) if default.is_file() else None


def _read_org_entries() -> Optional[List[Any]]:
    """Return the raw entries of the org list, or None when no orgs file is in use."""
    orgs_path = orgs_file_path()
    if not orgs_path:
        return None
    named = orgs_path != str(default_orgs_file())
    try:
        with open(os.path.expanduser(orgs_path), encoding="utf-8") as handle:
            document = json.load(handle)
    except OSError as e:
        raise ValueError(f"Cannot read {ORGS_FILE_ENV} at '{orgs_path}': {e}") from e
    except json.JSONDecodeError as e:
        raise ValueError(f"{ORGS_FILE_ENV} at '{orgs_path}' is not valid JSON: {e}") from e

    entries = document.get("orgs") if isinstance(document, dict) else None
    if not named and entries == []:
        # The setup command leaves the default file empty when every org is removed,
        # which means the customer is back to one organization.
        return None
    if not isinstance(entries, list) or not entries:
        raise ValueError(f"{ORGS_FILE_ENV} at '{orgs_path}' must contain a non-empty 'orgs' array")
    return entries


def load_org_labels() -> List[str]:
    """Return the configured org labels without resolving any key.

    Checking which orgs are loaded needs only their labels. Resolving keys here would
    leave a read-only server, such as a hosted replica that holds no key, unable to
    check coverage at all. Returns an empty list when RAPID7_ORGS_FILE is unset.

    Raises:
        ValueError: If the file is unreadable or malformed, an entry carries an inline
            api_key, or a label is duplicated.
    """
    entries = _read_org_entries()
    if entries is None:
        return []
    labels: List[str] = []
    for index, entry in enumerate(entries):
        _validate_org_entry(entry, index)
        label = entry["label"].strip()
        if label in labels:
            raise ValueError(f"orgs[{index}] reuses the label '{label}'. Labels must be unique.")
        labels.append(label)
    return labels


def load_org_configs() -> List[Dict[str, str]]:
    """Load one API credential per organization.

    The bulk export API scopes every export to the single org named in the calling
    token, so multi-org reporting needs one organization API key per org. This reads
    the org list from the JSON file named by RAPID7_ORGS_FILE:

        {
          "orgs": [
            {"label": "northern-retail", "key_ref": "R7_KEY_NORTHERN_RETAIL", "region": "us"},
            {"label": "payments",        "key_ref": "R7_KEY_PAYMENTS"}
          ]
        }

    'key_ref' names where the key lives, never the key itself. Each ref resolves from
    the environment first, then the macOS Keychain. 'region' is optional and falls back
    to RAPID7_REGION, then 'us'.

    When RAPID7_ORGS_FILE is unset, returns the single-org configuration as a
    one-entry list with a label of None, so callers need only one code path.

    Returns:
        List of dicts with keys: label, api_key, region, endpoint.

    Raises:
        ValueError: If the file is unreadable or malformed, a label is duplicated,
            an entry carries an inline api_key, a region is unknown, or any key
            cannot be resolved. Failing here is deliberate: a partially resolved
            org list would silently report a subset of the tenant as the whole.
    """
    entries = _read_org_entries()
    if entries is None:
        single = load_config()
        return [{**single, "label": None}]

    default_region = os.environ.get("RAPID7_REGION", "us")
    configs: List[Dict[str, str]] = []
    seen_labels: Dict[str, int] = {}
    seen_keys: Dict[str, str] = {}
    unresolved: List[str] = []

    for index, entry in enumerate(entries):
        _validate_org_entry(entry, index)
        label = entry["label"].strip()
        if label in seen_labels:
            raise ValueError(
                f"orgs[{index}] reuses the label '{label}' already used by orgs[{seen_labels[label]}]. "
                f"Labels key the export cache and the loaded data, so they must be unique."
            )
        seen_labels[label] = index

        region = entry.get("region") or default_region
        if region not in REGION_ENDPOINTS:
            valid_regions = ", ".join(sorted(REGION_ENDPOINTS.keys()))
            raise ValueError(f"orgs[{index}] ('{label}') has invalid region '{region}'. Valid: {valid_regions}")

        api_key = _resolve_secret(entry["key_ref"])
        if not api_key:
            unresolved.append(f"{label} (key_ref: {entry['key_ref']})")
            continue

        # Two labels resolving to one key means two exports of the same org. The
        # second load would overwrite the first, and the report would show a
        # complete portfolio while an org was missing from it entirely.
        if api_key in seen_keys:
            raise ValueError(
                f"orgs[{index}] ('{label}') resolves to the same API key as '{seen_keys[api_key]}'. "
                f"Each org needs its own organization key, otherwise both exports cover one org."
            )
        seen_keys[api_key] = label

        configs.append(
            {
                "label": label,
                "api_key": api_key,
                "region": region,
                "endpoint": REGION_ENDPOINTS[region],
            }
        )

    if unresolved:
        raise ValueError(
            "Could not resolve an API key for: "
            + "; ".join(unresolved)
            + ". Set each key_ref as an environment variable or, on macOS, store it in Keychain: "
            "security add-generic-password -s <key_ref> -a rapid7 -w <your-key>"
        )

    return configs
