# Rapid7 Bulk Export plugin

Exports Rapid7 InsightVM vulnerability, asset, policy and remediation data through the Bulk Export API, loads it into a local DuckDB database, and gives Claude SQL tools and an analysis skill to work with it.

This folder is both a Claude Code plugin and a Kiro power. For Kiro, see **AWS Kiro → Install the Power** in the [main README](https://github.com/rapid7/rapid7-bulk-export-mcp#1-set-up-your-ai-tool).

## Install

```
/plugin install rapid7-bulk-export --marketplace rapid7/rapid7-bulk-export-mcp
```

Requirements:

- Claude Code v2.1.275 or later.
- [uv](https://docs.astral.sh/uv/getting-started/installation/) on your `PATH`. The MCP server runs with `uvx` from the Python wheel attached to the matching [GitHub release](https://github.com/rapid7/rapid7-bulk-export-mcp/releases), so each plugin version runs the server code from its own release. `uvx` resolves the server's dependencies afresh within the wheel's version ranges.
- A Rapid7 Insight platform API key with Bulk Export access.

## Configuration

After you install, set the plugin's options. Run `/plugin`, open the **Installed** tab, select `rapid7-bulk-export` and choose **Configure options**:

| Option | Description |
|---|---|
| Rapid7 API key | Stored in your system's secure credential store, never in `settings.json`. Leave it empty only when you set up several organizations with `rapid7-orgs`. |
| Rapid7 region | The Insight platform region your organization is hosted in. Defaults to `us`. |

To set the key from your shell instead (to change the region too, use `'{"api_key":"%s","region":"eu"}'` with your region):

```bash
printf '{"api_key":"%s"}' "$RAPID7_API_KEY" | claude plugin configure rapid7-bulk-export@rapid7 --values-stdin
```

Run `/reload-plugins` afterwards. Use the same steps to change either value later.

Exported data is stored in `~/.rapid7_mcp`.

## What it provides

- **MCP server `rapid7-bulk-export`**: tools to start, check and download exports, load existing Parquet files, run SQL queries, and build dashboard reports.
- **Skill `rapid7-bulk-export`**: the export schema, analysis workflows and query patterns for vulnerability, policy and remediation analysis.

Try: `Load the latest vulnerability data from Rapid7`.

## More

Full documentation, other clients and self-hosting: [rapid7/rapid7-bulk-export-mcp](https://github.com/rapid7/rapid7-bulk-export-mcp).
