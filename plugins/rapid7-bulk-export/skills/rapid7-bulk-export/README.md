# Rapid7 Bulk Export Analysis Expert - Agent Skill

This is a standalone agent skill that provides domain expertise for analyzing Rapid7 InsightVM data exported via the Bulk Export API.

## What is This?

An agent skill is a markdown file that gives AI assistants (like Kiro) knowledge about a specific domain. This skill provides:

- Understanding of vulnerability data schema from Bulk Export API
- Common analysis patterns
- SQL query examples
- Best practices for security analysis

## Installation

### For Kiro

The Kiro power installs this skill together with the MCP server; see the [main README](https://github.com/rapid7/rapid7-bulk-export-mcp#readme). To install the skill on its own, unzip `rapid7-bulk-export-skill-<version>.zip` from the [latest release](https://github.com/rapid7/rapid7-bulk-export-mcp/releases/latest) into a `rapid7-bulk-export` skill directory, so `SKILL.md` and `references/` stay together:

```bash
# User-level (available in all workspaces)
unzip rapid7-bulk-export-skill-<version>.zip -d ~/.kiro/skills/rapid7-bulk-export

# Workspace-level (only in current workspace)
unzip rapid7-bulk-export-skill-<version>.zip -d .kiro/skills/rapid7-bulk-export
```

### For Other AI Assistants

The skill file is just a markdown document. You can:
- Include it in your prompts
- Add it to your context
- Reference it in conversations

## Usage

### In Kiro

Activate the skill in chat:

```
#rapid7-bulk-export
```

Or reference it when asking questions:

```
Using #rapid7-bulk-export, show me how to find critical vulnerabilities
```

### What It Does

The skill provides:
- ✅ Domain knowledge about vulnerability analysis
- ✅ SQL query patterns and examples
- ✅ Schema documentation
- ✅ Best practices and tips
- ❌ Does NOT execute queries (see MCP server for that)

## The MCP server is required

The skill works only with the Rapid7 Bulk Export MCP server. The skill gives the AI the domain knowledge, and the MCP server runs the exports and the queries. If the MCP server is not available, the skill tells the AI to stop and ask you to install and configure it. It does not give analysis without the server.

See the [full package documentation](https://github.com/rapid7/rapid7-bulk-export-mcp) for MCP server setup.

## Example Usage

### Getting Query Suggestions

```
You: #rapid7-bulk-export How do I find vulnerabilities with known exploits?

AI: Here's a SQL query to find vulnerabilities with known exploits:

SELECT vulnId, title, cvssV3Score, exploits, severity
FROM vulnerabilities
WHERE exploits IS NOT NULL
ORDER BY cvssV3Score DESC
LIMIT 20;

This will show you the top 20 vulnerabilities that have known exploits,
ordered by CVSS score...
```

### Understanding the Schema

```
You: #rapid7-bulk-export What columns are available for filtering?

AI: The vulnerabilities table has several key columns for filtering:

Identification:
- vulnId, assetId, instanceId

Severity/Risk:
- severity (Critical, Severe, Moderate, etc.)
- cvssV3Score (0-10)
- riskScore

Temporal:
- firstFoundTimestamp
- lastSeenTimestamp
...
```

### Analysis Guidance

```
You: #rapid7-bulk-export How should I prioritize remediation?

AI: For effective vulnerability remediation prioritization, consider:

1. Risk Factors:
   - CVSS score >= 9.0 (critical)
   - Known exploits present
   - Public-facing assets

2. Query Pattern:
   SELECT assetId, vulnId, title, cvssV3Score
   FROM vulnerabilities
   WHERE severity = 'Critical'
     AND exploits IS NOT NULL
   ORDER BY cvssV3Score DESC
...
```

## Limitations

The skill cannot run queries or read your data by itself. The MCP server does that, so install the full package with MCP server support before you use the skill.

## Updating

With the Claude Code plugin, run `claude plugin update rapid7-bulk-export@rapid7`. With the Kiro power, install it again from the same folder URL. Otherwise, unzip `rapid7-bulk-export-skill-<version>.zip` from the [latest release](https://github.com/rapid7/rapid7-bulk-export-mcp/releases/latest) over your installed copy.

## Related Resources

- [Full Package with MCP Server](https://github.com/rapid7/rapid7-bulk-export-mcp)
- [Rapid7 InsightVM Documentation](https://docs.rapid7.com/insightvm/)
- [Rapid7 Bulk Export API](https://docs.rapid7.com/insightvm/bulk-export-api/)
- [DuckDB SQL Reference](https://duckdb.org/docs/sql/introduction)

## License

MIT License - See main package for details

## Contributing

Found an issue or have a suggestion? Please open an issue in the main repository.
