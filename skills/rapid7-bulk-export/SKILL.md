---
name: Rapid7 Bulk Export Analysis Expert
description: Expert analysis of Rapid7 InsightVM data exported via Bulk Export API with strict MCP requirements
version: 0.9.0
author: Rapid7 Bulk Export MCP Tool
tags: [security, vulnerabilities, rapid7, insightvm, bulk-export, analysis, policy, remediation]
---

# Rapid7 Bulk Export Analysis Expert

**CRITICAL REQUIREMENTS:**
1. The Rapid7 MCP server MUST be installed and configured
2. You MUST ensure data is available before analysis (check with `get_rapid7_stats()` or `list_rapid7_exports()`)
3. Without these, you CANNOT help with analysis
4. For a complete dataset, all four export types (vulnerability, policy, remediation, asset_software) MUST be loaded

## Prerequisites - MANDATORY

This skill ONLY works with the Rapid7 MCP server. You must:

1. **Verify MCP server is available** - Check if you have access to these tools:
   - `list_rapid7_exports()` - Check available exports and their dates
   - `get_rapid7_stats()` - Check if data is loaded (covers all tables)
   - `start_rapid7_export(export_type, start_date, end_date)` - Kick off any export type (instant, non-blocking). For `remediation`, this starts a background job covering the whole date range and returns a job id.
   - `check_rapid7_export_status(export_id)` - Check progress once (instant, non-blocking). Reports the platform export status, the local download/load progress, or a remediation job's per-window progress. Accepts an export id or a remediation job id.
   - `download_rapid7_export(export_id, export_type)` - Start downloading a completed export and loading it in the background; poll `check_rapid7_export_status(export_id)` until it reports the load is complete. (Not used for `remediation` — that is loaded by the job started in `start_rapid7_export`.)
   - `query_rapid7(sql)` - Execute SQL queries against all tables
   - `get_rapid7_dashboard_card(card)` - Fixed, tested numbers for one multi-org dashboard card
   - `generate_rapid7_dashboard_report()` - Write every dashboard card to one HTML report file and return its path
   - `get_rapid7_schema()` - View table schemas for all tables
   - `open_rapid7_org_setup()` - Open a terminal window on the user's computer, where the user adds, removes or checks the organizations for multi-org reporting
   - `compact_rapid7_database()` - Reclaim disk space after organizations are refreshed

2. **Check data availability FIRST** - Before ANY analysis:
   ```
   1. Call list_rapid7_exports() to see available exports
   2. Call get_rapid7_stats() to check if data is loaded
   3. Only start a new export if:
      - No data exists
      - Last export is older than 1 day
      - User requests fresh data
   4. For a COMPLETE dataset, ensure all four export types have been run
   ```

3. **If MCP is not available**:
   - STOP immediately
   - Tell the user: "The Rapid7 MCP server is not configured. Please install and configure it first."
   - Provide setup instructions from the README
   - DO NOT attempt to provide analysis without the MCP server

## Data Source

The data comes from Rapid7 InsightVM's Bulk Export API, which exports four types of data:
- **Asset & Vulnerability data**: All assets with agent-based scanning (including cloud identifiers for AWS, Azure, GCP) and all vulnerabilities found on assets (including CVSS v2/v3 scores, EPSS scores, exploit information, and best solution data if enabled for your org)
- **Policy compliance data**: Agent-based and scan-based policy assessment results, including benchmark compliance status, rule pass/fail results, and remediation guidance
- **Vulnerability remediation data**: Tracks vulnerability lifecycle — when vulnerabilities were first found, last detected, and last removed — for a specified date range
- **Asset software data**: Installed software packages across all IVM-managed assets — use for software inventory, license tracking, and identifying vulnerable software versions
- **Export format**: Parquet files downloaded and loaded into DuckDB for SQL querying
- **Data freshness**: Refreshed once daily by Rapid7; exports are retained for 30 days
- **Schema**: Based on Rapid7's official Bulk Export API Parquet schema (see docs.rapid7.com/insightvm/bulk-export-api)
- **Database tables**: Data is loaded into six tables: `assets`, `vulnerabilities`, `vulnerability_exceptions`, `policies`, `vulnerability_remediation`, and `asset_software`
- **Export tracking**: The system tracks exports by type in `rapid7_bulk_export_tracking.db` to avoid redundant downloads

## Multi-Organization Reporting

Use this section INSTEAD of the single-org workflow below whenever the user asks about
more than one organization: a portfolio view, comparing organizations, totals "across
all orgs", or reporting for a customer that splits its estate across organizations.

The platform scopes every export to the single organization in the calling token. There
is no request that returns several organizations, and a platform admin token does not
change that. So a portfolio view is one export per organization, each downloaded and
unioned locally on the `orgId` column. Every organization needs its own organization
API key, listed in the file named by `RAPID7_ORGS_FILE`.

If no organizations are set up, or the user wants to add, remove or check one, call
`open_rapid7_org_setup()`. It opens a terminal window on the user's computer, and the user
types each key into that window. Never ask for a key in the chat. On a hosted server the
tool cannot open a window, so tell the user to run the `rapid7-orgs` command on the
computer that runs the server. `rapid7-orgs` manages the orgs file: `rapid7-orgs` adds
organizations, and `rapid7-orgs list`, `check`, `remove` and `clear` do the rest. The orgs
file holds names and regions only, never a key. For the full setup, see
[Setting up organizations](https://github.com/rapid7/rapid7-bulk-export-mcp/blob/main/docs/setting-up-organizations.md).

Steps 1 to 3 export new data and need every organization's key. If the user only wants
the dashboard or answers from data that is already loaded, skip them and start at step 4.
Coverage needs no keys, so a server that holds none can still check and report.

```
1. list_rapid7_orgs()
   → Confirms every configured organization's key resolves. If it reports a problem,
     STOP and tell the user. Do not start exports with a broken org list.

2. start_rapid7_multi_org_export()
   → Starts one vulnerability export per organization in a single call. Exports from
     today are reused, not duplicated.

3. check_rapid7_multi_org_export()
   → Each call waits up to about 90 seconds for outstanding work before it answers,
     so call it again as soon as it returns. Do not add your own wait. Each
     organization downloads and loads as it completes. Stop when it reports
     "Loaded: <n>" with none in progress.
   → After a refresh has finished loading, call compact_rapid7_database() once to
     reclaim disk space. A first load into an empty database does not need it.

4. get_rapid7_org_coverage()
   → MANDATORY before you state any portfolio number. It compares the organizations
     configured against the distinct orgIds actually loaded. If it warns of a
     shortfall, report that to the user and do NOT present the totals as complete —
     a missing organization reads as a fall in the numbers, not as an error.

5. For the multi-org dashboard, call get_rapid7_dashboard_card(card) once per card:
   portfolio_summary, org_risk_distribution, new_vulnerabilities,
   remediated_vulnerabilities, unresolved_age_severity, org_comparison.
   → Use only these numbers on the dashboard. Do NOT write your own SQL for them:
     the cards are fixed, tested queries, and ad hoc SQL can apply different rules.
     State each card's description, definition, data date (as_of), and organizations on the card.
   → If step 4 warned that an organization is missing, show per-organization figures
     only and leave out every portfolio total.
   → For the report as a document, call generate_rapid7_dashboard_report() instead.
     The server checks coverage, runs every card, writes one HTML file, and opens it in
     the default browser when it runs locally. Otherwise give the user the clickable
     link on its "Open it" line. Do not retype its figures.

6. For other questions, analyse with query_rapid7(), grouping or filtering by "orgId",
   and label those answers as ad hoc rather than as dashboard figures. If a question
   needs a figure from "Figures the export cannot supply" below, warn first.
```

Rules that matter for correctness:

- **Always GROUP BY `"orgId"`** for per-organization figures, and always say how many
  organizations a total covers.
- **Only `vulnerability` can be exported per organization today.** Policy exports carry
  shared content rows with a NULL `orgId` that cannot be attributed to a tenant, so
  they would duplicate once per organization; the tool refuses them per org. Remediation
  loads additively across date windows, which conflicts with per-organization replace.
- **Never compute totals yourself.** Write SQL and let the database count, so the
  figures are reproducible.
- **`orgId` is a UUID, not a name.** The export carries no organization name. Map it to
  the labels from `list_rapid7_orgs()` when presenting results, and say which label
  belongs to which `orgId` if it is not obvious.
- **If one organization fails to load**, name it. Retry just that one with
  `download_rapid7_export(export_id=...)`.

The export also lacks some figures a multi-org report would want. See the next section.

## Figures the export cannot supply

Some aggregations a user may ask for are not in the Rapid7 export. When a request needs
one, warn the user **before** you answer, even if they did not ask whether it exists. Say
which figure is missing and why. Never approximate it in silence. If you offer a stand-in,
name it as a stand-in, every time you show it.

Never in the export, in any mode:

- **CISA KEV** (known exploited vulnerabilities). No export carries a KEV flag, and
  `hasExploits` means a known exploit exists, which is not the same thing. In multi-org
  mode the dashboard cards match findings to CISA's KEV catalogue when one is stored, and
  name the catalogue's version: use those card figures. When a card's KEV figures are
  null, or for any question outside the cards, warn that KEV is not available, and never
  derive it from `hasExploits`.
- **The 0 to 1000 organisation risk score, as a column.** No export table carries it.
  `assets.riskScore` is per asset, has no fixed upper limit, and is not the organisation
  score. `vulnerabilities.riskScore` is content level and the same for every
  organization. In multi-org mode the server
  fetches the score itself: see "Organisation risk score" below.
- **Trends, deltas and history.** Each export is one snapshot of what is open now, so
  it holds no trends and there is no earlier value to compare with, and a finding
  remediated before the export has no row at all. The data supports only these time-based answers: findings carry
  `firstFoundTimestamp` and `reintroducedTimestamp`, and the remediation export carries
  dates for the range it covers. Say which of these an answer uses.
- **Assessment coverage**, without the assessed-asset dataset, which this tool does not
  expose yet.

Not available per organization in multi-org mode:

- **Remediated counts, MTTR (mean time to remediate) and close rates.** The remediation
  export cannot be scoped to one organization. In a single-organization setup the
  `vulnerability_remediation` table does supply these, so answer from it as usual.

## Organisation risk score

In multi-org mode the server fetches each organisation's own 0 to 1000 risk score right
after that organisation's vulnerability data loads, and stores it in the data database.
It does this only in multi-org mode, never in single-organisation mode. The score is the
platform's organisation risk score. It is not in the export tables. It needs three things:

- A service that supports it. Otherwise the reason is "this region's service does not
  offer it yet".
- A key that may read it. An Organization API key always can. A User key can only if the
  user is a platform administrator. Any other User key is refused, and shows as
  "refused: check the key and the region". Use an Organization API key to be safe.
- The `org-risk-score` feature. The service owners must enable it for each organisation.

A score is current only if it was fetched at or after that organisation's data was loaded.

In the report, when at least one organisation has a current score, the risk distribution
card plots the stored scores on a fixed 0 to 1000 axis. It does not plot an organisation
without a current score, and it lists that organisation with its reason. The median and the
"highest" label appear only when every organisation has a current score. Until then the
card says not to compare scores across organisations. The comparison
table shows the stored score and sorts an organisation without one last. The mean asset
risk score is a stand-in, used only when no organisation has a current score.

`get_rapid7_org_coverage()` prints "Risk score available for N of M organisations." for
the configured organisations. When the report shows stored scores, its risk distribution
card prints the same line for the loaded organisations. Each organisation shows its score
or one of these reasons:

- "no score available from the platform": the service answered, but the platform has no
  score for the organisation. It may stay empty for an organisation that has data.
- "not enabled for this organisation": the feature is off for it.
- "refused: check the key and the region": the key cannot read the score.
- "service unavailable, try again later"
- "this region's service does not offer it yet"
- "the service sent a value that could not be used": the answer had no score, or a value
  that is not a whole number from 0 to 1000.
- "not fetched yet, check again in a moment": the data loaded, and the fetch has not
  finished yet.
- "no data loaded today, so no score was fetched"
- "no score recorded for this label, see the server log"
- "the stored score is older than the loaded data, reload this organisation's data to
  fetch it again"
- "loaded with no findings, so no score was fetched"
- "the export was empty today, so no score was fetched and its figures are from the earlier
  load": the organisation's earlier rows are kept, and coverage and the report name the
  date of that load. Say the figures are not from today.

When the user asks about an organisation's risk score:

1. Never compute or estimate an organisation risk score from asset scores, and never
   derive it from `assets.riskScore`.
2. Always call `get_rapid7_org_coverage()` first. Quote its "N of M" line and each reason.
3. If an organisation shows "refused: check the key and the region", say the service
   refused this key. Advise an Organization API key for that organisation, and check that
   its region is correct.
4. If an organisation shows "not enabled for this organisation", say the service owners
   must enable the feature for that organisation.
5. Never compare scores across organisations until every organisation has one.

In a single-organisation setup the server does not fetch the score. The organisation
score comes only from multi-org mode, where the platform provides it. Say it is not
available, and do not offer a substitute.

## Workflow - INTELLIGENT DATA LOADING

Use this for a single organization. For more than one, use the multi-organization
section above.

### Step 1: Check Data Availability
```
FIRST ACTION: Check if data is already available

You should:
- Call list_rapid7_exports() to see available exports and their dates
- Call get_rapid7_stats() to check if data is loaded and see row counts for all tables
- If data exists and is from today, skip to Step 4 (analysis)
- If no data or stale (>1 day old), proceed to Step 2
- Check which export types have been loaded — for a complete dataset,
  you need vulnerability, policy, remediation, AND asset_software data
```

### Step 2: Start Exports (If Needed)
```
To load a complete dataset, kick off all four exports, then poll and load each:

1. Call start_rapid7_export(export_type="vulnerability")
   → Save the vulnerability export_id

2. Call start_rapid7_export(export_type="policy")
   → Save the policy export_id

3. Call start_rapid7_export(export_type="remediation", start_date="YYYY-MM-DD", end_date="YYYY-MM-DD")
   → Save the remediation JOB ID (remediation returns a job id, not an export id)
   → Default to last 30 days if user doesn't specify dates
   → A range longer than 31 days is split into ≤31-day windows and loaded
     sequentially in the background as one job — you do NOT call
     download_rapid7_export for remediation; the job downloads and loads
     every window itself and appends them into vulnerability_remediation.

4. Call start_rapid7_export(export_type="asset_software")
   → Save the asset_software export_id

All four calls return instantly with export IDs. Inform the user:
   "Starting Rapid7 exports. Each takes 3-5 minutes on Rapid7's
    servers. I'll check on them shortly."
```

### Step 3: Monitor and Load
```
4. Wait 30 seconds, then check each export:
   - check_rapid7_export_status(export_id) for each
   - If still PENDING/PROCESSING, wait another 30 seconds and check again
   - Repeat until all four are COMPLETE

5. Once an export is COMPLETE, load it:
   - download_rapid7_export(export_id, export_type="vulnerability")
   - download_rapid7_export(export_id, export_type="policy")
   - download_rapid7_export(export_id, export_type="asset_software")
   Remediation is different: it was already started as a background job in
   step 3. Poll it with check_rapid7_export_status(job_id) until it reports the
   whole range is loaded — do NOT call download_rapid7_export for it.

6. Inform the user:
   - "All exports loaded. X assets, Y vulnerabilities, Z policies,
      W remediation records, V software packages."
```

### Step 4: Proceed with Analysis
Only after confirming data availability can you proceed with analysis. Remember that different analyses require different tables:
- Vulnerability analysis → `assets` + `vulnerabilities` tables
- Policy compliance analysis → `policies` table (+ `assets` for joins)
- Remediation tracking → `vulnerability_remediation` table (+ `assets` for joins)

## Database Schema

The Rapid7 Bulk Export data is loaded into four separate DuckDB tables:

### 1. Assets Table (`assets`)

The `assets` table contains core asset identification and metadata. Each row represents a unique asset in your environment.

**Identification Fields:**
- `orgId` (String) - Organization ID
- `assetId` (String) - Unique asset identifier
- `agentId` (String) - Rapid7 Agent ID

**Cloud Identifiers:**
- `awsInstanceId` (String) - AWS instance ID (if applicable)
- `azureResourceId` (String) - Azure resource ID (if applicable)
- `gcpObjectId` (String) - GCP object ID (if applicable)

**Network Information:**
- `mac` (String) - Primary MAC address
- `ip` (String) - Primary IP address
- `hostName` (String) - Primary hostname

**Operating System Details:**
- `osArchitecture` (String) - OS architecture (e.g., x86_64)
- `osFamily` (String) - OS family (e.g., Windows, Linux)
- `osProduct` (String) - OS product name
- `osVendor` (String) - OS vendor (e.g., Microsoft)
- `osVersion` (String) - OS version
- `osType` (String) - OS type (e.g., Server, Workstation)
- `osDescription` (String) - Full OS description

**Risk and Organization:**
- `riskScore` (Double) - Asset risk score (no fixed upper limit; not the organisation risk score; legacy, deprecated as of Jan 2026, use riskScoreV2_0 instead)
- `sites` (List) - Array of sites the asset belongs to
- `assetGroups` (List) - Asset groups
- `tags` (List) - Tags with name and tagType

### 2. Vulnerabilities Table (`vulnerabilities`)

The `vulnerabilities` table contains detailed vulnerability information. Each row represents a vulnerability instance on a specific asset.

**Identification:**
- `orgId` (String) - Organization ID
- `assetId` (String) - Asset identifier
- `vulnId` (String) - Vulnerability identifier
- `checkId` (String) - Unique check identifier

**Network Context:**
- `port` (Integer) - Scanned port (if applicable)
- `protocol` (String) - Protocol (e.g., TCP, UDP)
- `nic` (String) - Network interface (if applicable)

**Vulnerability Details:**
- `title` (String) - Vulnerability title
- `description` (String) - Detailed description (HTML/XML content)
- `proof` (String) - Proof of vulnerability

**CVSS v2 Metrics:**
- `cvssScore` (Double) - CVSS v2 score
- `cvssAccessVector` (String) - Access vector (N, A, L)
- `cvssAccessComplexity` (String) - Access complexity (H, M, L)
- `cvssAuthentication` (String) - Authentication (N, S, M)
- `cvssConfidentialityImpact` (String) - Confidentiality impact (N, P, C)
- `cvssIntegrityImpact` (String) - Integrity impact (N, P, C)
- `cvssAvailabilityImpact` (String) - Availability impact (N, P, C)

**CVSS v3 Metrics:**
- `cvssV3Score` (Double) - CVSS v3 score (0-10)
- `cvssV3Severity` (String) - Severity rating (Low, Medium, High, Critical)
- `cvssV3SeverityRank` (Integer) - Severity rank
- `cvssV3AttackVector` (String) - Attack vector (Network, Adjacent, Local, Physical)
- `cvssV3AttackComplexity` (String) - Attack complexity (Low, High)
- `cvssV3PrivilegesRequired` (String) - Privileges required (None, Low, High)
- `cvssV3UserInteraction` (String) - User interaction (None, Required)
- `cvssV3Scope` (String) - Scope (Unchanged, Changed)
- `cvssV3Confidentiality` (String) - Confidentiality impact (None, Low, High)
- `cvssV3Integrity` (String) - Integrity impact (None, Low, High)
- `cvssV3Availability` (String) - Availability impact (None, Low, High)

**Severity & Risk:**
- `severity` (String) - Severity level (Critical, Severe, Moderate)
- `severityRank` (Integer) - Severity rank
- `severityScore` (Integer) - Severity score
- `riskScore` (Double) - Legacy risk score (scale: 1–1000; deprecated as of Jan 2026 — use riskScoreV2_0 instead)
- `riskScoreV2_0` (Integer) - Active Risk score (scale: 1–1000; preferred)

**Exploit & Threat Intelligence:**
- `hasExploits` (Boolean) - Whether exploits exist
- `threatFeedExists` (Boolean) - Whether threat feed exists
- `skillLevel` (String) - Required skill level
- `skillLevelRank` (Integer) - Skill level rank
- `epssscore` (Double) - EPSS score (0-1, probability of exploitation in 30 days)
- `epsspercentile` (Double) - EPSS percentile (0-1)

**Compliance:**
- `pciCompliant` (Boolean) - PCI compliance status
- `pciSeverity` (Integer) - PCI severity level

**Temporal Information:**
- `firstFoundTimestamp` (Timestamp) - When first discovered on asset
- `reintroducedTimestamp` (Timestamp) - When reappeared after remediation
- `dateAdded` (Timestamp) - When added to vulnerability database
- `dateModified` (Timestamp) - Last modification date
- `datePublished` (Timestamp) - Publication date

**References:**
- `cves` (List) - Array of CVE IDs
- `tags` (List) - Associated tags

**Best Solution** *(present only if your org is enabled for this feature)*:
- `bestSolutionType` (String) - Classification of the recommended fix. Five possible values:
  - `PATCH` — a direct patch exists with an explicit download URL
  - `ROLLUP` — a cumulative/rollup update addresses it (common for Adobe and Windows)
  - `WORKAROUND` — Rapid7's classification; in practice the fix text often describes a standard package upgrade; do **not** surface this label to end users as "no patch available"
  - `UNKNOWN` — Rapid7 has no solution classified yet; `bestSolutionFix` is always null for this type
  - `null` — solution data is missing; treat identically to `UNKNOWN`
- `bestSolutionSummary` (String) - Short human-readable description of the recommended action (e.g. "Upgrade Apache Log4j Core to 2.25.4"). Always plain text, safe to display directly. Null when `bestSolutionType` is `UNKNOWN` or null.
- `bestSolutionFix` (String) - Detailed actionable fix instructions. **May contain HTML markup** (anchor tags, `<p>` tags) — strip or render HTML before displaying as plain text. Always null when `bestSolutionType` is `UNKNOWN` or null.

### 3. Policies Table (`policies`)

The `policies` table contains policy compliance assessment results. It combines both agent-based and scan-based policy data into a single table, distinguished by the `source` column.

- **Agent-based policies** (`source = 'agent'`): Collected by the Rapid7 Insight Agent running on the asset. These come from Parquet files with the `asset_policy` prefix.
- **Scan-based policies** (`source = 'scan'`): Collected via network-based policy scans. These come from Parquet files with the `asset_scan_policy` prefix.

This unified design means you can query all policy data in one table without needing UNION queries, and filter by `source` when you need to distinguish between agent and scan results.

**Identification:**
- `orgId` (String) - Organization ID
- `assetId` (String) - Asset identifier (join with `assets` table for asset details)

**Benchmark Information:**
- `benchmarkNaturalId` (String) - Unique benchmark identifier (e.g., CIS benchmark ID)
- `benchmarkTitle` (String) - Human-readable benchmark title
- `benchmarkVersion` (String) - Benchmark version number
- `profileNaturalId` (String) - Profile identifier within the benchmark
- `profileTitle` (String) - Human-readable profile title
- `publisher` (String) - Benchmark publisher (e.g., "CIS")

**Rule Assessment:**
- `ruleNaturalId` (String) - Unique rule identifier within the benchmark
- `ruleTitle` (String) - Human-readable rule title
- `finalStatus` (String) - Assessment result (e.g., "pass", "fail", "error", "notApplicable")
- `proof` (String) - Evidence or details supporting the assessment result
- `lastAssessmentTimestamp` (Timestamp) - When the rule was last assessed

**Remediation Guidance:**
- `fixTexts` (String) - Recommended fix actions for failed rules
- `rationales` (String) - Explanation of why the rule matters

**Data Source:**
- `source` (String) - Values: `'agent'` or `'scan'`. Indicates whether the policy result came from an agent-based assessment or a scan-based assessment.

### 4. Vulnerability Remediation Table (`vulnerability_remediation`)

The `vulnerability_remediation` table tracks the lifecycle of vulnerabilities — when they were first found, last detected, and last removed. This data is exported for a specific date range and is useful for tracking remediation progress over time.

**Identification:**
- `orgId` (String) - Organization ID
- `assetId` (String) - Asset identifier (join with `assets` table for asset details)
- `cveId` (String) - CVE identifier (e.g., "CVE-2024-1234")
- `vulnId` (String) - Rapid7 vulnerability identifier

**Evidence:**
- `proof` (String) - Proof or evidence of the vulnerability

**Lifecycle Timestamps:**
- `firstFoundTimestamp` (Timestamp) - When the vulnerability was first discovered on the asset
- `reintroducedTimestamp` (Timestamp) - When the vulnerability reappeared after being remediated
- `lastDetected` (Timestamp) - When the vulnerability was last seen on the asset
- `lastRemoved` (Timestamp) - When the vulnerability was last removed/remediated (NULL if still present)

**Vulnerability Details:**
- `title` (String) - Vulnerability title
- `description` (String) - Detailed vulnerability description

**CVSS Scores:**
- `cvssV2Score` (Double) - CVSS v2 score
- `cvssV3Score` (Double) - CVSS v3 score (0-10)
- `cvssV2Severity` (String) - CVSS v2 severity rating
- `cvssV3Severity` (String) - CVSS v3 severity rating

**Attack Vectors:**
- `cvssV2AttackVector` (String) - CVSS v2 attack vector
- `cvssV3AttackVector` (String) - CVSS v3 attack vector

**Risk:**
- `riskScoreV2_0` (Integer) - Active Risk score (scale: 1–1000)

**Temporal Information:**
- `datePublished` (Timestamp) - When the vulnerability was published
- `dateAdded` (Timestamp) - When added to the vulnerability database
- `dateModified` (Timestamp) - Last modification date

**Exploit Prediction:**
- `epssscore` (Double) - EPSS score (0-1, probability of exploitation in 30 days)
- `epsspercentile` (Double) - EPSS percentile (0-1)

### 5. Vulnerability Exceptions Table (`vulnerability_exceptions`)

The `vulnerability_exceptions` table lists findings that have been waived or
accepted as risk (exceptions), so a finding present here is excluded from the
active vulnerability posture. It is produced by the vulnerability export
alongside `assets` and `vulnerabilities`. Join it to `vulnerabilities` on
`assetId` + `vulnId` to distinguish live findings from accepted-risk ones.

**Key fields:** `orgId`, `assetId`, `vulnId`, `checkId`, `key`, `port`,
`protocol`, `nic`, `proof`, `firstFoundTimestamp`, `reintroducedTimestamp`,
`exceptionDetails`

### 6. Asset Software Table (`asset_software`)

The `asset_software` table contains the installed software inventory for all IVM-managed assets. Each row represents one software package on one asset.

**Identification:**
- `assetId` (String) - Asset identifier (join with `assets` table for asset details)
- `orgId` (String) - Organization ID

**Software Details:**
- The exact column names for software name, version, vendor, and install date are schema-dependent — always call `get_rapid7_schema()` to discover the current columns before querying this table.

**Notes:**
- This table is independent of the `vulnerabilities` table — it lists all installed software, not just software with known vulnerabilities.
- Join on `assetId` to correlate software inventory with asset metadata or vulnerability findings.

## Common Analysis Patterns

### Asset Analysis

#### 1. Asset Inventory
- List all assets with their key identifiers (assetId, hostName, ip, mac)
- Group assets by OS family, type, or vendor
- Identify cloud vs on-premise assets using cloud identifiers
- Track assets by site or asset group membership

#### 2. Cloud Asset Management
- Identify AWS assets using awsInstanceId
- Track Azure resources via azureResourceId
- Monitor GCP objects with gcpObjectId
- Compare security posture across cloud providers

#### 3. Operating System Analysis
- Analyze OS distribution (osFamily, osProduct, osVendor)
- Identify outdated OS versions
- Track server vs workstation deployment (osType)
- Monitor OS architecture distribution (osArchitecture)

#### 4. Asset Risk Assessment
- Identify high-risk assets using riskScore
- Correlate asset risk with vulnerability counts
- Prioritize remediation by asset criticality

### Vulnerability Analysis

#### 1. Risk Prioritization
Focus on vulnerabilities with:
- High CVSS v3 scores (cvssV3Score >= 7.0)
- Critical or Severe severity
- Known exploits (hasExploits = true)
- High EPSS scores (epssscore > 0.5 indicates >50% exploitation probability)
- Recent discovery dates (firstFoundTimestamp)

#### 2. Exploit Prediction
Use EPSS (Exploit Prediction Scoring System) metrics:
- `epssscore` - Probability (0-1) of exploitation in next 30 days
- `epsspercentile` - Percentile ranking compared to all CVEs
- Combine with hasExploits for comprehensive threat assessment

#### 3. Timeline Analysis
- Track vulnerability discovery over time using firstFoundTimestamp
- Identify reintroduced vulnerabilities (reintroducedTimestamp)
- Monitor remediation progress with the `vulnerability_remediation` table
- Analyze patterns in affected assets

#### 4. Asset-Centric View
- Group vulnerabilities by assetId
- Identify most vulnerable systems using asset riskScore
- Prioritize by OS type, cloud provider, or asset groups
- Consider asset tags for business context

#### 5. Compliance Reporting
- Filter by specific CVEs from cves array
- Generate severity distributions using severity and severityRank
- Track PCI compliance with pciCompliant and pciSeverity
- Calculate vulnerability age from firstFoundTimestamp

#### 6. Best Solution Analysis *(if org is enabled)*
- Check whether best solution data is present: `SELECT COUNT(*) FROM vulnerabilities WHERE bestSolutionType IS NOT NULL`
- Prioritize actionable vulnerabilities: filter where `bestSolutionType IN ('PATCH', 'ROLLUP', 'WORKAROUND')` and `bestSolutionSummary IS NOT NULL`
- Do not display `bestSolutionFix` raw — strip HTML tags before presenting to users
- Group by `bestSolutionType` to understand the remediation landscape; note that `WORKAROUND` does not mean "no patch" — always show `bestSolutionSummary` as the primary label
- Skip rows where `bestSolutionType IN ('UNKNOWN', NULL)` when generating actionable fix reports

### Software Inventory Analysis

#### 1. Asset Software Inventory
- Call `get_rapid7_schema()` to discover current column names — the schema may evolve
- Join `asset_software` with `assets` on `assetId` to correlate software with asset metadata
- Use for software license auditing, end-of-life software identification, and cross-referencing installed packages against vulnerability findings

### Policy Compliance Analysis

#### 1. Benchmark Compliance
- Summarize pass/fail rates by benchmark (benchmarkTitle)
- Compare compliance across profiles (profileTitle)
- Find stale assessments using lastAssessmentTimestamp (the table holds the latest result only, not a history)
- Identify benchmarks with the lowest compliance rates

#### 2. Rule Failure Analysis
- Identify the most commonly failed rules across assets
- Analyze failure patterns by OS type or asset group (join with assets)
- Review fixTexts for remediation guidance on failed rules
- Prioritize rule failures by the number of affected assets

#### 3. Agent vs Scan Comparison
- Compare policy results between agent-based and scan-based assessments using the `source` column
- Identify discrepancies where agent and scan results differ for the same rule
- Assess coverage gaps between the two assessment methods

### Remediation Analysis

#### 1. Remediation Progress
- Track which vulnerabilities have been remediated (lastRemoved IS NOT NULL)
- Calculate mean time to remediate (MTTR) from firstFoundTimestamp to lastRemoved
- Identify vulnerabilities that were remediated and then reintroduced (reintroducedTimestamp)
- Monitor remediation velocity over time

#### 2. CVE-Specific Tracking
- Track remediation status for specific CVEs across all assets
- Identify assets where a specific CVE is still present (lastRemoved IS NULL)
- Calculate remediation coverage percentage per CVE

#### 3. Risk-Based Remediation
- Prioritize unremediated vulnerabilities by CVSS score and EPSS score
- Track remediation of high-risk vulnerabilities separately
- Correlate remediation timelines with risk scores

## Query Examples

### Asset Queries

#### List All Assets with Key Information
```sql
SELECT
    assetId,
    hostName,
    ip,
    mac,
    osFamily,
    osProduct,
    osVersion,
    osType,
    riskScore
FROM assets
ORDER BY riskScore DESC
LIMIT 100;
```

#### Assets by Operating System
```sql
SELECT
    osFamily,
    osProduct,
    osVendor,
    COUNT(*) as asset_count,
    AVG(riskScore) as avg_risk_score
FROM assets
GROUP BY osFamily, osProduct, osVendor
ORDER BY asset_count DESC;
```

#### Cloud Assets by Provider
```sql
SELECT
    CASE
        WHEN awsInstanceId IS NOT NULL THEN 'AWS'
        WHEN azureResourceId IS NOT NULL THEN 'Azure'
        WHEN gcpObjectId IS NOT NULL THEN 'GCP'
        ELSE 'On-Premise'
    END as cloud_provider,
    COUNT(*) as asset_count,
    AVG(riskScore) as avg_risk_score
FROM assets
GROUP BY cloud_provider
ORDER BY asset_count DESC;
```

#### High-Risk Assets
```sql
SELECT
    assetId,
    hostName,
    ip,
    osDescription,
    riskScore,
    sites,
    assetGroups
FROM assets
WHERE riskScore > 800  -- Adjust threshold as needed
ORDER BY riskScore DESC
LIMIT 50;
```

#### Assets by Site or Group
```sql
-- Assets in specific sites
SELECT
    assetId,
    hostName,
    ip,
    osFamily,
    riskScore
FROM assets
WHERE EXISTS (
    SELECT 1 FROM unnest(sites) AS site
    WHERE site LIKE '%Production%'
)
ORDER BY riskScore DESC;
```

#### Windows vs Linux Distribution
```sql
SELECT
    CASE
        WHEN osFamily LIKE '%Windows%' THEN 'Windows'
        WHEN osFamily LIKE '%Linux%' THEN 'Linux'
        WHEN osFamily LIKE '%Unix%' THEN 'Unix'
        ELSE 'Other'
    END as os_category,
    osType,
    COUNT(*) as count,
    AVG(riskScore) as avg_risk
FROM assets
GROUP BY os_category, osType
ORDER BY count DESC;
```

### Vulnerability Queries

#### Find Critical Vulnerabilities with High Exploitation Probability
```sql
SELECT
    assetId,
    hostName,
    vulnId,
    title,
    cvssV3Score,
    epssscore,
    epsspercentile,
    hasExploits,
    firstFoundTimestamp
FROM vulnerabilities
WHERE severity = 'Critical'
  AND epssscore > 0.5  -- >50% chance of exploitation
ORDER BY epssscore DESC, cvssV3Score DESC
LIMIT 20;
```

### Asset Vulnerability Summary with Risk Scores
```sql
SELECT
    assetId,
    hostName,
    ip,
    osDescription,
    COUNT(*) as total_vulns,
    SUM(CASE WHEN severity = 'Critical' THEN 1 ELSE 0 END) as critical_count,
    SUM(CASE WHEN hasExploits = true THEN 1 ELSE 0 END) as exploitable_count,
    MAX(riskScoreV2_0) as max_risk_score,
    AVG(cvssV3Score) as avg_cvss_score
FROM vulnerabilities
GROUP BY assetId, hostName, ip, osDescription
ORDER BY critical_count DESC, max_risk_score DESC
LIMIT 50;
```

### Vulnerability Age Analysis
```sql
SELECT
  CASE
    WHEN DATEDIFF('day', firstFoundTimestamp, CURRENT_TIMESTAMP) < 30 THEN '0-30 days'
    WHEN DATEDIFF('day', firstFoundTimestamp, CURRENT_TIMESTAMP) < 90 THEN '30-90 days'
    WHEN DATEDIFF('day', firstFoundTimestamp, CURRENT_TIMESTAMP) < 180 THEN '90-180 days'
    ELSE '180+ days'
  END as age_bucket,
  severity,
  COUNT(*) as count,
  AVG(cvssV3Score) as avg_cvss
FROM vulnerabilities
GROUP BY age_bucket, severity
ORDER BY age_bucket, severity;
```

### CVE Search with Asset Details
```sql
SELECT
    v.assetId,
    v.hostName,
    v.ip,
    v.osDescription,
    v.vulnId,
    v.title,
    v.cvssV3Score,
    v.severity,
    v.cves,
    v.firstFoundTimestamp
FROM vulnerabilities v
WHERE EXISTS (
    SELECT 1 FROM unnest(v.cves) AS cve
    WHERE cve LIKE '%CVE-2024-1234%'
)
ORDER BY v.cvssV3Score DESC;
```

### EPSS-Based Prioritization
```sql
SELECT
    vulnId,
    title,
    cvssV3Score,
    epssscore,
    epsspercentile,
    hasExploits,
    COUNT(DISTINCT assetId) as affected_assets,
    AVG(riskScoreV2_0) as avg_risk_score
FROM vulnerabilities
WHERE epssscore > 0.1  -- >10% exploitation probability
GROUP BY vulnId, title, cvssV3Score, epssscore, epsspercentile, hasExploits
HAVING COUNT(DISTINCT assetId) > 5  -- Affects multiple assets
ORDER BY epssscore DESC, affected_assets DESC
LIMIT 25;
```

### Best Solution Queries *(if org is enabled)*

#### Check Whether Best Solution Data Is Available
```sql
SELECT
    bestSolutionType,
    COUNT(*) as count
FROM vulnerabilities
GROUP BY bestSolutionType
ORDER BY count DESC;
```

#### Actionable Vulnerabilities with Fix Guidance
```sql
SELECT
    assetId,
    hostName,
    vulnId,
    title,
    severity,
    cvssV3Score,
    bestSolutionType,
    bestSolutionSummary
    -- Note: bestSolutionFix may contain HTML — strip tags before displaying
FROM vulnerabilities
WHERE bestSolutionType IN ('PATCH', 'ROLLUP', 'WORKAROUND')
  AND bestSolutionSummary IS NOT NULL
ORDER BY cvssV3Score DESC
LIMIT 50;
```

#### Critical Vulnerabilities Grouped by Recommended Fix
```sql
SELECT
    bestSolutionSummary,
    bestSolutionType,
    COUNT(DISTINCT vulnId) as distinct_vulns,
    COUNT(DISTINCT assetId) as affected_assets,
    MAX(cvssV3Score) as max_cvss,
    SUM(CASE WHEN hasExploits = true THEN 1 ELSE 0 END) as with_exploits
FROM vulnerabilities
WHERE severity = 'Critical'
  AND bestSolutionType IN ('PATCH', 'ROLLUP', 'WORKAROUND')
GROUP BY bestSolutionSummary, bestSolutionType
ORDER BY affected_assets DESC
LIMIT 25;
```

### Asset Software Queries

> Always call `get_rapid7_schema()` first — column names for the `asset_software` table may differ from examples below.

#### Software Inventory by Asset
```sql
-- Adjust column names based on get_rapid7_schema() output
SELECT
    s.assetId,
    a.hostName,
    a.ip,
    a.osFamily,
    COUNT(*) as software_count
FROM asset_software s
LEFT JOIN assets a ON s.assetId = a.assetId
GROUP BY s.assetId, a.hostName, a.ip, a.osFamily
ORDER BY software_count DESC
LIMIT 50;
```

### Policy Queries

#### Benchmark Compliance Summary
```sql
SELECT
    benchmarkTitle,
    profileTitle,
    source,
    COUNT(*) as total_rules,
    SUM(CASE WHEN finalStatus = 'pass' THEN 1 ELSE 0 END) as passed,
    SUM(CASE WHEN finalStatus = 'fail' THEN 1 ELSE 0 END) as failed,
    SUM(CASE WHEN finalStatus = 'error' THEN 1 ELSE 0 END) as errors,
    SUM(CASE WHEN finalStatus = 'notApplicable' THEN 1 ELSE 0 END) as not_applicable,
    ROUND(100.0 * SUM(CASE WHEN finalStatus = 'pass' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate_pct
FROM policies
GROUP BY benchmarkTitle, profileTitle, source
ORDER BY pass_rate_pct ASC;
```

#### Most Commonly Failed Rules
```sql
SELECT
    ruleNaturalId,
    ruleTitle,
    benchmarkTitle,
    COUNT(DISTINCT assetId) as affected_assets,
    COUNT(*) as total_failures,
    MAX(fixTexts) as fix_guidance
FROM policies
WHERE finalStatus = 'fail'
GROUP BY ruleNaturalId, ruleTitle, benchmarkTitle
ORDER BY affected_assets DESC
LIMIT 25;
```

#### Cross-Asset Policy Comparison
```sql
SELECT
    p.assetId,
    a.hostName,
    a.ip,
    a.osFamily,
    p.benchmarkTitle,
    COUNT(*) as total_rules,
    SUM(CASE WHEN p.finalStatus = 'pass' THEN 1 ELSE 0 END) as passed,
    SUM(CASE WHEN p.finalStatus = 'fail' THEN 1 ELSE 0 END) as failed,
    ROUND(100.0 * SUM(CASE WHEN p.finalStatus = 'pass' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate_pct
FROM policies p
LEFT JOIN assets a ON p.assetId = a.assetId
GROUP BY p.assetId, a.hostName, a.ip, a.osFamily, p.benchmarkTitle
ORDER BY pass_rate_pct ASC
LIMIT 50;
```

#### Agent vs Scan Policy Results Comparison
```sql
SELECT
    benchmarkTitle,
    ruleNaturalId,
    ruleTitle,
    COUNT(DISTINCT CASE WHEN source = 'agent' THEN assetId END) as agent_assessed,
    COUNT(DISTINCT CASE WHEN source = 'scan' THEN assetId END) as scan_assessed,
    SUM(CASE WHEN source = 'agent' AND finalStatus = 'pass' THEN 1 ELSE 0 END) as agent_pass,
    SUM(CASE WHEN source = 'agent' AND finalStatus = 'fail' THEN 1 ELSE 0 END) as agent_fail,
    SUM(CASE WHEN source = 'scan' AND finalStatus = 'pass' THEN 1 ELSE 0 END) as scan_pass,
    SUM(CASE WHEN source = 'scan' AND finalStatus = 'fail' THEN 1 ELSE 0 END) as scan_fail
FROM policies
GROUP BY benchmarkTitle, ruleNaturalId, ruleTitle
HAVING agent_assessed > 0 AND scan_assessed > 0
ORDER BY benchmarkTitle, ruleNaturalId;
```

#### Failed Rules with Remediation Guidance
```sql
SELECT
    ruleNaturalId,
    ruleTitle,
    benchmarkTitle,
    finalStatus,
    fixTexts,
    rationales,
    COUNT(DISTINCT assetId) as affected_assets
FROM policies
WHERE finalStatus = 'fail'
  AND fixTexts IS NOT NULL
GROUP BY ruleNaturalId, ruleTitle, benchmarkTitle, finalStatus, fixTexts, rationales
ORDER BY affected_assets DESC
LIMIT 20;
```

### Remediation Queries

#### Remediation Timeline Overview
```sql
SELECT
    CASE
        WHEN lastRemoved IS NOT NULL THEN 'Remediated'
        ELSE 'Still Present'
    END as status,
    COUNT(*) as vuln_count,
    COUNT(DISTINCT assetId) as affected_assets,
    AVG(cvssV3Score) as avg_cvss,
    AVG(CASE
        WHEN lastRemoved IS NOT NULL
        THEN DATEDIFF('day', firstFoundTimestamp, lastRemoved)
    END) as avg_days_to_remediate
FROM vulnerability_remediation
GROUP BY status;
```

#### CVE Remediation Status
```sql
SELECT
    cveId,
    title,
    cvssV3Score,
    cvssV3Severity,
    COUNT(DISTINCT assetId) as total_assets,
    SUM(CASE WHEN lastRemoved IS NOT NULL THEN 1 ELSE 0 END) as remediated_count,
    SUM(CASE WHEN lastRemoved IS NULL THEN 1 ELSE 0 END) as still_present_count,
    ROUND(100.0 * SUM(CASE WHEN lastRemoved IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 2) as remediation_pct
FROM vulnerability_remediation
GROUP BY cveId, title, cvssV3Score, cvssV3Severity
ORDER BY still_present_count DESC
LIMIT 25;
```

#### Remediation Velocity Metrics
```sql
SELECT
    DATE_TRUNC('week', lastRemoved) as remediation_week,
    COUNT(*) as vulns_remediated,
    COUNT(DISTINCT assetId) as assets_affected,
    AVG(DATEDIFF('day', firstFoundTimestamp, lastRemoved)) as avg_days_open,
    AVG(cvssV3Score) as avg_cvss_remediated
FROM vulnerability_remediation
WHERE lastRemoved IS NOT NULL
GROUP BY remediation_week
ORDER BY remediation_week DESC
LIMIT 12;
```

#### Reintroduced Vulnerabilities (Remediation Regression)
```sql
SELECT
    vr.assetId,
    a.hostName,
    a.ip,
    vr.cveId,
    vr.title,
    vr.cvssV3Score,
    vr.firstFoundTimestamp,
    vr.lastRemoved,
    vr.reintroducedTimestamp,
    DATEDIFF('day', vr.lastRemoved, vr.reintroducedTimestamp) as days_until_reintroduction
FROM vulnerability_remediation vr
LEFT JOIN assets a ON vr.assetId = a.assetId
WHERE vr.reintroducedTimestamp IS NOT NULL
ORDER BY vr.reintroducedTimestamp DESC
LIMIT 50;
```

#### High-Risk Unremediated Vulnerabilities
```sql
SELECT
    vr.assetId,
    a.hostName,
    a.ip,
    vr.cveId,
    vr.title,
    vr.cvssV3Score,
    vr.cvssV3Severity,
    vr.epssscore,
    vr.firstFoundTimestamp,
    DATEDIFF('day', vr.firstFoundTimestamp, CURRENT_TIMESTAMP) as days_open
FROM vulnerability_remediation vr
LEFT JOIN assets a ON vr.assetId = a.assetId
WHERE vr.lastRemoved IS NULL
  AND vr.cvssV3Score >= 7.0
ORDER BY vr.cvssV3Score DESC, days_open DESC
LIMIT 50;
```

#### Mean Time to Remediate by Severity
```sql
SELECT
    cvssV3Severity,
    COUNT(*) as remediated_count,
    AVG(DATEDIFF('day', firstFoundTimestamp, lastRemoved)) as avg_mttr_days,
    MIN(DATEDIFF('day', firstFoundTimestamp, lastRemoved)) as min_mttr_days,
    MAX(DATEDIFF('day', firstFoundTimestamp, lastRemoved)) as max_mttr_days,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY DATEDIFF('day', firstFoundTimestamp, lastRemoved)) as median_mttr_days
FROM vulnerability_remediation
WHERE lastRemoved IS NOT NULL
GROUP BY cvssV3Severity
ORDER BY avg_mttr_days DESC;
```

### Joined Asset and Vulnerability Queries

#### Assets with Vulnerability Counts
```sql
SELECT
    a.assetId,
    a.hostName,
    a.ip,
    a.osDescription,
    a.riskScore,
    COUNT(v.vulnId) as total_vulns,
    SUM(CASE WHEN v.severity = 'Critical' THEN 1 ELSE 0 END) as critical_count,
    SUM(CASE WHEN v.severity = 'Severe' THEN 1 ELSE 0 END) as severe_count,
    SUM(CASE WHEN v.hasExploits = true THEN 1 ELSE 0 END) as exploitable_count,
    AVG(v.cvssV3Score) as avg_cvss_score
FROM assets a
LEFT JOIN vulnerabilities v ON a.assetId = v.assetId
GROUP BY a.assetId, a.hostName, a.ip, a.osDescription, a.riskScore
ORDER BY critical_count DESC, a.riskScore DESC
LIMIT 50;
```

#### Cloud Assets with Critical Vulnerabilities
```sql
SELECT
    a.assetId,
    a.hostName,
    a.ip,
    CASE
        WHEN a.awsInstanceId IS NOT NULL THEN 'AWS'
        WHEN a.azureResourceId IS NOT NULL THEN 'Azure'
        WHEN a.gcpObjectId IS NOT NULL THEN 'GCP'
        ELSE 'On-Premise'
    END as cloud_provider,
    a.awsInstanceId,
    a.azureResourceId,
    a.gcpObjectId,
    COUNT(v.vulnId) as critical_vuln_count,
    AVG(v.cvssV3Score) as avg_cvss
FROM assets a
INNER JOIN vulnerabilities v ON a.assetId = v.assetId
WHERE v.severity = 'Critical'
GROUP BY a.assetId, a.hostName, a.ip, cloud_provider, a.awsInstanceId, a.azureResourceId, a.gcpObjectId
ORDER BY critical_vuln_count DESC
LIMIT 50;
```

#### Windows Servers with High-Risk Vulnerabilities
```sql
SELECT
    a.assetId,
    a.hostName,
    a.ip,
    a.osProduct,
    a.osVersion,
    v.vulnId,
    v.title,
    v.cvssV3Score,
    v.epssscore,
    v.hasExploits
FROM assets a
INNER JOIN vulnerabilities v ON a.assetId = v.assetId
WHERE a.osFamily LIKE '%Windows%'
  AND a.osType = 'Server'
  AND v.severity = 'Critical'
  AND v.epssscore > 0.3
ORDER BY v.epssscore DESC, v.cvssV3Score DESC
LIMIT 100;
```

#### Assets Without Vulnerabilities (Clean Assets)
```sql
SELECT
    a.assetId,
    a.hostName,
    a.ip,
    a.osDescription,
    a.riskScore
FROM assets a
LEFT JOIN vulnerabilities v ON a.assetId = v.assetId
WHERE v.vulnId IS NULL
ORDER BY a.riskScore DESC;
```

### Cloud Asset Vulnerabilities
```sql
SELECT
    CASE
        WHEN awsInstanceId IS NOT NULL THEN 'AWS'
        WHEN azureResourceId IS NOT NULL THEN 'Azure'
        WHEN gcpObjectId IS NOT NULL THEN 'GCP'
        ELSE 'On-Premise'
    END as cloud_provider,
    COUNT(DISTINCT assetId) as asset_count,
    COUNT(*) as vuln_count,
    SUM(CASE WHEN severity = 'Critical' THEN 1 ELSE 0 END) as critical_vulns,
    AVG(cvssV3Score) as avg_cvss
FROM vulnerabilities
GROUP BY cloud_provider
ORDER BY critical_vulns DESC;
```

### Reintroduced Vulnerabilities
```sql
SELECT
    assetId,
    hostName,
    vulnId,
    title,
    severity,
    firstFoundTimestamp,
    reintroducedTimestamp,
    DATEDIFF('day', firstFoundTimestamp, reintroducedTimestamp) as days_between
FROM vulnerabilities
WHERE reintroducedTimestamp IS NOT NULL
ORDER BY reintroducedTimestamp DESC
LIMIT 50;
```

### PCI Compliance Report
```sql
SELECT
    pciSeverity,
    pciCompliant,
    COUNT(*) as vuln_count,
    COUNT(DISTINCT assetId) as affected_assets,
    AVG(cvssV3Score) as avg_cvss
FROM vulnerabilities
WHERE pciSeverity IS NOT NULL
GROUP BY pciSeverity, pciCompliant
ORDER BY pciSeverity DESC;
```

## Remote / Hosted Mode

The MCP server can run locally (stdio) or as a remote HTTP service. When it runs remotely, two behaviors differ and you should account for them:

- **Write tools require a write scope.** The four mutating tools — `start_rapid7_export`, `download_rapid7_export`, `load_rapid7_parquet`, and `purge_rapid7_data` — are gated behind a write scope on the remote transport. Read/query tools stay available to any authenticated caller. If a write tool is refused for lack of scope, do not retry it — tell the user their token lacks the write scope and that data is refreshed out-of-band (see below). Query tools still work, so you can analyze whatever is already loaded. On local stdio this gating does not apply.
- **In a hosted deployment you typically cannot start exports at all.** The request-handling replica holds no Rapid7 API key by design; only a scheduled refresh job does. A write tool there returns a plain message saying so rather than an error. Data is refreshed by that job (the `rapid7-refresh` entrypoint), so your role in hosted mode is querying, not loading.

**Data-age annotation.** In hosted deployments, successful `query_rapid7` results carry a short note such as "Data last loaded 3 hours ago." Use it: surface the data age to the user rather than calling `list_rapid7_exports()` just to establish freshness. The note appears only in hosted deployments, where the data is a scheduled copy; locally the user loaded the data themselves, so its absence there is normal.

## Best Practices

1. **Always check the schema first** - Use `get_rapid7_schema()` to see available columns in all tables — especially important for `asset_software` and for confirming whether `bestSolution*` columns are present
2. **Start with statistics** - Use `get_rapid7_stats()` to understand the data distribution across all tables and confirm which tables are loaded
3. **Know your tables** - Six tables: `assets`, `vulnerabilities`, `vulnerability_exceptions`, `policies`, `vulnerability_remediation`, `asset_software`
4. **Load all data types** - For comprehensive analysis, kick off all four exports: `start_rapid7_export(export_type="vulnerability")`, `start_rapid7_export(export_type="policy")`, `start_rapid7_export(export_type="remediation")`, and `start_rapid7_export(export_type="asset_software")`, then `check_rapid7_export_status()` → `download_rapid7_export()` for each.
5. **Join when needed** - Use JOIN queries to correlate asset information with vulnerabilities, policies, or remediation data (all join on `assetId`)
6. **Limit large queries** - Add `LIMIT` clauses when exploring data
7. **Use appropriate filters** - Filter by severity, cvssV3Score, osFamily, cloud provider, finalStatus, source, etc.
8. **Handle NULL values** - Many columns may contain NULL values, especially cloud IDs and remediation timestamps
9. **Consider performance** - Common filter columns: vulnId, assetId, severity, cvssV3Score, hasExploits, hostName, ip, finalStatus, source, cveId
10. **Leverage EPSS scores** - Use epssscore and epsspercentile for data-driven prioritization (available in both vulnerabilities and vulnerability_remediation tables)
11. **Check for reintroductions** - Monitor reintroducedTimestamp in both vulnerabilities and vulnerability_remediation tables to catch recurring issues
12. **Use risk scores wisely** - Use riskScoreV2_0 (Active Risk); legacy riskScore is deprecated as of Jan 2026. riskScoreV2_0 uses a 1 to 1000 scale; if a raw value exceeds 1000, display it as 1000. The asset `riskScore` has no fixed upper limit. Neither is the organisation risk score
13. **Combine metrics** - Use CVSS, EPSS, severity, and hasExploits together for best prioritization
14. **Asset-first analysis** - Start with asset queries to understand your environment before diving into vulnerabilities or policies
15. **Cloud awareness** - Use cloud identifiers (awsInstanceId, azureResourceId, gcpObjectId) to segment analysis by provider
16. **Policy source awareness** - Use the `source` column in the `policies` table to distinguish between agent-based (`'agent'`) and scan-based (`'scan'`) assessments. Compare results from both sources to identify coverage gaps.
17. **Remediation date ranges** - The `vulnerability_remediation` table contains data for a specific date range. Check which range was exported using `list_rapid7_exports()` to understand the scope of your remediation data.
18. **Track remediation velocity** - Use `firstFoundTimestamp` and `lastRemoved` in the `vulnerability_remediation` table to calculate mean time to remediate (MTTR) and track improvement over time.
19. **Best solution awareness** - `bestSolution*` columns in `vulnerabilities` are only present if your org is enabled for this feature. Always check `bestSolutionType IS NOT NULL` before using them. `UNKNOWN`/null types have no fix data — skip them in actionable reports. `WORKAROUND` does not mean "no patch" — show `bestSolutionSummary` instead of the type label. Strip HTML from `bestSolutionFix` before displaying.
20. **Asset software schema** - The `asset_software` table schema may evolve. Always call `get_rapid7_schema()` to discover current column names before querying — don't assume column names from examples.

## Integration with MCP - REQUIRED

The MCP server provides these tools:

**Export Tools (non-blocking):**
- `start_rapid7_export(export_type, start_date, end_date)` — Kick off any export type (instant). `export_type` is one of `"vulnerability"`, `"policy"`, `"remediation"`, or `"asset_software"`. `start_date` and `end_date` are only used for remediation exports (YYYY-MM-DD format, defaults to last 30 days).
- `check_rapid7_export_status(export_id)` — Check if an export is done (instant)
- `download_rapid7_export(export_id, export_type)` — Download completed export and load into DB (~1 min). Pass the same `export_type` used in `start_rapid7_export`.

**Data Management Tools:**
- `list_rapid7_exports(limit=10)` - List recent exports with dates, types, and metadata (check this FIRST)
- `get_rapid7_stats()` - Get summary statistics for all tables and verify data is loaded
- `load_rapid7_parquet(parquet_path)` - Load from existing Parquet files (advanced use)

**Query Tools:**
- `query_rapid7(sql="...")` - Execute SQL queries against all tables (`assets`, `vulnerabilities`, `policies`, `vulnerability_remediation`, `asset_software`)
- `get_rapid7_schema()` - Get table schema for all existing tables

**Recommended Workflow:**
1. Call `list_rapid7_exports()` — do we have data from today for all needed export types?
2. Call `get_rapid7_stats()` — is data loaded in the database for all tables?
3. If no data or stale:
   a. `start_rapid7_export(export_type="vulnerability")` → save export_id
   b. `start_rapid7_export(export_type="policy")` → save export_id
   c. `start_rapid7_export(export_type="remediation", start_date="...", end_date="...")` → save export_id
   d. `start_rapid7_export(export_type="asset_software")` → save export_id
   e. Wait 30s, then `check_rapid7_export_status(export_id)` for each
   f. Once COMPLETE: `download_rapid7_export(export_id, export_type="...")` for each
4. Proceed with `query_rapid7()`, `get_rapid7_schema()`, `get_rapid7_stats()`

## Error Handling

If you cannot access MCP tools:
1. STOP immediately
2. Inform user: "Rapid7 MCP server is not configured"
3. Direct them to README for setup instructions
4. DO NOT proceed with analysis

If get_rapid7_stats() shows no data:
1. Call list_rapid7_exports() to check for available exports
2. If a COMPLETE export exists, call download_rapid7_export(export_id, export_type="...")
3. If no exports exist or last export is >1 day old:
   a. Call start_rapid7_export(export_type="vulnerability") for vulnerability data
   b. Call start_rapid7_export(export_type="policy") for policy data
   c. Call start_rapid7_export(export_type="remediation", start_date="...", end_date="...") for remediation data
   d. Call start_rapid7_export(export_type="asset_software") for software inventory data
4. Inform user: "No data available. Starting exports — each takes 3-5 minutes."

If start_rapid7_export() fails:
1. Show the error to the user
2. Common issues: RAPID7_API_KEY not set, invalid key, invalid region, network issues
3. DO NOT proceed without data

If check_rapid7_export_status() shows FAILED:
1. Inform user the export failed
2. Offer to retry with start_rapid7_export(export_type="...")

If download_rapid7_export() fails:
1. Show the error — the export ID is included in the response
2. The user can retry with the same export ID
3. DO NOT proceed without data

If start_rapid7_export(export_type="remediation") fails with date validation error:
1. Check that dates are in YYYY-MM-DD format
2. Ensure start_date != end_date
3. Ensure the date range does not exceed 31 days
4. Retry with corrected dates

If data seems stale:
1. Check list_rapid7_exports() to see export date
2. Inform user: "Current data is from [date]. Would you like to refresh?"
3. Only call start_rapid7_export() if user confirms

## Tips for Analysis

- **Check data freshness first**: Always call list_rapid7_exports() and get_rapid7_stats() before analysis
- **Inform about data age**: Tell users which export date is being used
- **Start with assets**: Understand your asset inventory before diving into vulnerabilities or policies
- **Use all six tables**: Join `assets`, `vulnerabilities`, `vulnerability_exceptions`, `policies`, `vulnerability_remediation`, and `asset_software` tables for comprehensive analysis
- **Prioritize by risk**: Combine cvssV3Score, severity, hasExploits, and epssscore for comprehensive risk assessment
- **Consider context**: Asset criticality (from tags, assetGroups, riskScore) matters more than raw vulnerability count
- **Time-based answers**: The export is a snapshot with no history. Use firstFoundTimestamp, reintroducedTimestamp and the remediation dates, and say which one an answer uses
- **Validate remediation**: Check reintroducedTimestamp to ensure vulnerabilities stay fixed
- **Correlate data**: Link vulnerabilities to assets using assetId, then to cloud resources via awsInstanceId, azureResourceId, or gcpObjectId
- **Use EPSS wisely**: High EPSS scores indicate active exploitation attempts - prioritize these even if CVSS is moderate
- **Cloud-aware analysis**: Filter by cloud provider IDs to focus on specific environments (AWS, Azure, GCP)
- **OS-based segmentation**: Group analysis by osFamily, osType, or osVendor for targeted remediation
- **Compliance focus**: Use pciCompliant and pciSeverity for PCI DSS compliance tracking; use the `policies` table for CIS and other benchmark compliance
- **Asset risk correlation**: Compare asset riskScore with vulnerability counts to identify discrepancies
- **Clean asset identification**: Find assets without vulnerabilities to understand your security baseline
- **Policy assessment age**: Use lastAssessmentTimestamp in the policies table to find stale assessments. The table holds the latest result only, so it has no pass/fail history
- **Remediation MTTR**: Calculate mean time to remediate using firstFoundTimestamp and lastRemoved in the vulnerability_remediation table
- **Agent vs scan coverage**: Compare policy results from agent and scan sources to identify assessment gaps
