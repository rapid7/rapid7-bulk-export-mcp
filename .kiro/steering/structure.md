# Project Structure

```
rapid7-bulk-export-mcp/
├── src/                          # Main package (installed as 'src')
│   ├── mcp_server.py             # FastMCP server: tools, prompt, write-scope gating, entry point
│   ├── orchestrator.py           # Export, download and load orchestration (MCP tools and CLI)
│   ├── cli.py                    # rapid7-refresh foreground refresh
│   ├── orgs_cli.py               # rapid7-orgs: set up the orgs for multi-org reporting
│   ├── setup_launcher.py         # Opens the rapid7-orgs menu in a terminal window
│   ├── region_detect.py          # Finds the region an API key belongs to
│   ├── keystore.py               # Org keys in the operating system key store
│   ├── config.py                 # Environment config, orgs file, REGION_ENDPOINTS
│   ├── auth.py                   # Bearer-token auth for the HTTP transport
│   ├── artifact_store.py         # Database artifact publish and fetch (hosted mode)
│   ├── azure_blob.py             # Azure Blob backend for the artifact store
│   ├── graphql_client.py         # GraphQL HTTP client for Rapid7 API
│   ├── export_manager.py         # Export lifecycle (create, poll, status, date chunking)
│   ├── export_tracker.py         # DuckDB-based export metadata tracker (reuse same-day exports)
│   ├── download.py               # Parquet file downloading from Rapid7 URLs
│   ├── duckdb_loader.py          # DuckDB table management, Parquet loading, querying
│   ├── db_utils.py               # Shared DuckDB connection settings
│   ├── dashboard_queries.py      # Fixed SQL behind the multi-org dashboard cards
│   ├── dashboard_report.py       # Renders the cards as one HTML report
│   ├── report_charts.py          # Inline SVG charts for the report
│   ├── kev_catalogue.py          # CISA KEV catalogue fetch and store
│   ├── risk_score.py             # Fetches the organisation risk score
│   └── risk_score_coverage.py    # Which orgs have a risk score, and why not
├── tests/                        # Test suite (pytest), one or more test files per module
├── icon-light.png -> plugins/rapid7-bulk-export/.claude-plugin/icon.png  # MCPB icon (symlink)
├── icon-dark.png                 # MCPB dark-theme icon
├── .claude-plugin/marketplace.json  # Claude Code marketplace listing the plugin below
├── plugins/rapid7-bulk-export/   # One plugin folder for both Kiro (Agent Plugins) and Claude Code
│   ├── plugin.json               # Agent Plugins manifest (name, version, activation keywords)
│   ├── mcp.json                  # Agent Plugins server: uvx from the release wheel
│   ├── .claude-plugin/           # Claude plugin.json (userConfig for key and region) + icon.png
│   ├── .mcp.json                 # Claude server: uvx from the release wheel, key and region from userConfig
│   └── skills/rapid7-bulk-export/  # SKILL.md + README + references/analysis-workflows.md
├── docs/                         # Guides (authentication, organizations, hosting) and demo GIFs
├── run_server.py                 # Thin entry point for MCPB/uv direct execution
├── pyproject.toml                # Package metadata, dependencies, tool config
├── manifest.json                 # MCPB manifest (canonical version source)
├── Makefile                      # Build, lint, test, release automation
├── cortex.yaml                   # Rapid7 service metadata
└── .kiro/steering/               # AI assistant steering rules
```

## Architecture Patterns

- **Single-package layout**: All source lives in `src/` and is installed as the `src` package.
- **Entry points**: `rapid7-mcp-server` (`src.mcp_server:main`), `rapid7-refresh` (`src.cli:main`) and `rapid7-orgs` (`src.orgs_cli:main`).
- **Global state**: The MCP server uses a module-level `db` variable (VulnerabilityDatabase instance) initialized on first use.
- **Two databases**:
  - `rapid7_bulk_export.db`: main DuckDB with vulnerability, asset, policy, KEV and load metadata tables
  - `rapid7_bulk_export_tracking.db`: export metadata tracker for same-day reuse
- **Prefix-based routing**: Parquet files from the API are routed to DuckDB tables based on their prefix (for example, `asset_vulnerability` to the `vulnerabilities` table).
- **Multi-org mode**: an orgs file (`RAPID7_ORGS_FILE`, else `orgs.json` in the data directory) lists orgs by `label`, `key_ref` and optional `region`. Without it the server runs single-org from `RAPID7_API_KEY`.
- **Write tools**: nine tools carry the `write` tag (`WRITE_TOOL_TAG`) and need the write scope on the HTTP transport.
- **Tool annotations**: Each MCP tool uses `ToolAnnotations` to declare read-only, destructive, and idempotent hints.

## Conventions

- Test files mirror source files: `src/config.py` → `tests/test_config.py`
- Tests use class-based grouping (`class TestXxx`) with descriptive method names
- Mocking via `unittest.mock.patch` and the `responses` library for HTTP
- Property-based tests use `hypothesis` with the `@pytest.mark.property` marker
- All user-facing output goes to `sys.stderr`. MCP communication uses stdio, or streamable HTTP when `MCP_TRANSPORT=http`
- Security-sensitive SQL uses `# nosec B608` annotations where dynamic queries are safe by design
