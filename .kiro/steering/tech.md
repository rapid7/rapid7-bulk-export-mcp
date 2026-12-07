# Tech Stack & Build System

## Language & Runtime

- Python >= 3.11

## Build System

- **Hatchling** as the build backend (`pyproject.toml`)
- **uv** as the package manager and task runner (lockfile: `uv.lock`)

## Core Dependencies

| Library | Purpose |
|---------|---------|
| fastmcp | MCP server framework (stdio and streamable HTTP transports, bearer-token auth) |
| duckdb | Local analytical database for Parquet data |
| pyarrow | Parquet file reading |
| requests | HTTP client for Rapid7 GraphQL API |
| keyring | Org API keys in the operating system key store |
| azure-storage-blob, azure-identity | Database artifact storage in hosted mode |

## Dev Dependencies

| Library | Purpose |
|---------|---------|
| pytest | Test framework |
| hypothesis | Property-based testing |
| responses | HTTP request mocking |
| ruff | Linter and formatter |
| bandit | Security static analysis |

## Common Commands

```bash
# Install dependencies
uv sync

# Run tests
uv run pytest --tb=short

# Lint (check only)
uv run ruff check src/ tests/
uv run ruff format --check src/ tests/

# Lint (auto-fix)
uv run ruff check --fix src/ tests/
uv run ruff format src/ tests/

# Security scan
uv run bandit -r src/ -c pyproject.toml

# Run the MCP server locally
uv run rapid7-mcp-server

# Headless refresh, and multi-org setup
uv run rapid7-refresh
uv run rapid7-orgs menu

# Version check (all files in sync)
make check-version

# Bump version
make bump-version V=x.y.z

# Build release artifacts
make package

# Full release (verify + build + publish)
make release
```

## Configuration

- `RAPID7_API_KEY`: Rapid7 InsightVM API key. Not needed when an orgs file is in use
- `RAPID7_REGION`: region identifier (`us`, `us2`, `us3`, `eu`, `ca`, `au`, `ap`, `me1`, `aps2`), default `us`
- `RAPID7_ORGS_FILE`: orgs file for multi-org mode. The default is `orgs.json` in the data directory
- `DATA_DIR`, else `PLUGIN_DATA`, else `~/.rapid7_mcp`: data directory
- `MCP_TRANSPORT=http` with `MCP_AUTH_JWKS_URI`, `MCP_AUTH_ISSUER` and `MCP_AUTH_AUDIENCE`: remote mode

## Code Quality Rules

- **Ruff** config: target Python 3.11, line length 120, rules E/F/W/I (isort)
- **Bandit** skips: B110 (bare except pass), B112 (try-except-continue)
- **Pytest** markers: `property`, `unit`, `integration`
- **Hypothesis** max examples: 100
