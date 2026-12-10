.PHONY: help version check-version bump-version lint lint-fix security test local-test \
       local-multi-org-test docker-build docker-test docker-clean package-mcpb package-skill \
       package-wheel package create-release release clean

SHELL := /usr/bin/env bash
VERSION := $(shell jq -r '.version' manifest.json)
# One folder is both the Agent Plugins (Kiro) plugin and the Claude Code plugin.
PLUGIN := plugins/rapid7-bulk-export
PLUGIN_MANIFESTS := $(PLUGIN)/plugin.json $(PLUGIN)/.claude-plugin/plugin.json
# mcp.json is the Agent Plugins server file and .mcp.json the Claude Code one.
PLUGIN_SERVERS := $(PLUGIN)/mcp.json $(PLUGIN)/.mcp.json
SKILL_DIR := $(PLUGIN)/skills/rapid7-bulk-export
WHEEL := rapid7_vulnerability_export-$(VERSION)-py3-none-any.whl
# The plugin's servers run this release asset, so its URL must move with every version.
WHEEL_URL = https://github.com/rapid7/rapid7-bulk-export-mcp/releases/download/v$(1)/rapid7_vulnerability_export-$(1)-py3-none-any.whl

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------------------
# Version
# ---------------------------------------------------------------------------

version: ## Print the current version
	@echo $(VERSION)

check-version: ## Verify all version files are in sync
	@MANIFEST_VER=$(VERSION); \
	TOML_VER=$$(grep '^version' pyproject.toml | head -1 | sed 's/.*"\(.*\)".*/\1/'); \
	SKILL_VER=$$(grep '^  version:' $(SKILL_DIR)/SKILL.md | head -1 | sed 's/.*"\(.*\)".*/\1/'); \
	echo "manifest.json:  $$MANIFEST_VER"; \
	echo "pyproject.toml: $$TOML_VER"; \
	echo "SKILL.md:       $$SKILL_VER"; \
	if [ "$$MANIFEST_VER" != "$$TOML_VER" ]; then \
		echo "ERROR: manifest.json ($$MANIFEST_VER) != pyproject.toml ($$TOML_VER)"; exit 1; \
	fi; \
	if [ "$$MANIFEST_VER" != "$$SKILL_VER" ]; then \
		echo "ERROR: manifest.json ($$MANIFEST_VER) != SKILL.md ($$SKILL_VER)"; exit 1; \
	fi; \
	for f in $(PLUGIN_MANIFESTS); do \
		V=$$(jq -r '.version' $$f); echo "$$f: $$V"; \
		if [ "$$MANIFEST_VER" != "$$V" ]; then echo "ERROR: manifest.json ($$MANIFEST_VER) != $$f ($$V)"; exit 1; fi; \
	done; \
	for f in $(PLUGIN_SERVERS); do \
		URL=$$(jq -r '.mcpServers["rapid7-bulk-export"].args[1]' $$f); \
		if [ "$$URL" != "$(call WHEEL_URL,$(VERSION))" ]; then echo "ERROR: $$f runs $$URL, expected $(call WHEEL_URL,$(VERSION))"; exit 1; fi; \
	done; \
	echo "All versions in sync: $$MANIFEST_VER"

bump-version: ## Set a new version: make bump-version V=0.3.0
	@if [ -z "$(V)" ]; then \
		echo "Usage: make bump-version V=0.3.0"; exit 1; \
	fi
	@if ! echo "$(V)" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+'; then \
		echo "Error: Version must be semver (e.g., 0.3.0)"; exit 1; \
	fi
	jq --arg v "$(V)" '.version = $$v' manifest.json > manifest.tmp && mv manifest.tmp manifest.json
	sed -i.bak 's/^version = ".*"/version = "$(V)"/' pyproject.toml && rm -f pyproject.toml.bak
	sed -i.bak 's/^  version: .*/  version: "$(V)"/' $(SKILL_DIR)/SKILL.md && rm -f $(SKILL_DIR)/SKILL.md.bak
	for f in $(PLUGIN_MANIFESTS); do \
		jq --arg v "$(V)" '.version = $$v' $$f > plugin.tmp && mv plugin.tmp $$f || exit 1; \
	done
	for f in $(PLUGIN_SERVERS); do \
		jq --arg u "$(call WHEEL_URL,$(V))" '.mcpServers["rapid7-bulk-export"].args[1] = $$u' $$f > mcp.tmp && mv mcp.tmp $$f || exit 1; \
	done
	uv lock
	@echo "Bumped to $(V)"

# ---------------------------------------------------------------------------
# Quality
# ---------------------------------------------------------------------------

lint: ## Run ruff linter and format check
	uv run ruff check src/ tests/
	uv run ruff format --check src/ tests/

security: ## Run bandit security scan
	uv run bandit -r src/ -c pyproject.toml

lint-fix: ## Auto-fix lint and format issues
	uv run ruff check --fix src/ tests/
	uv run ruff format src/ tests/

test: ## Run the full test suite (unit + Docker integration test)
	@echo "Running unit tests..."
	@uv run pytest --tb=short
	@echo ""
	@echo "Running Docker integration test..."
	@$(MAKE) docker-test

local-test: ## Run end-to-end live test against the real Rapid7 API (requires RAPID7_API_KEY)
	@if [ -z "$$RAPID7_API_KEY" ]; then \
		echo ""; \
		echo "RAPID7_API_KEY is not set."; \
		echo ""; \
		echo "Set it directly:"; \
		echo "  export RAPID7_API_KEY=<your-key>"; \
		echo "  make local-test"; \
		echo ""; \
		echo "Or via 1Password CLI:"; \
		echo "  op run --env-file=.env.1password -- make local-test"; \
		echo ""; \
		echo "  (.env.1password example:)"; \
		echo "  RAPID7_API_KEY=op://vault/Rapid7 API/credential"; \
		echo "  RAPID7_REGION=us"; \
		exit 1; \
	fi
	@echo "Running live end-to-end test against Rapid7 API (region: $${RAPID7_REGION:-us})..."
	uv run pytest tests/test_local_e2e.py -v -s --tb=short

local-multi-org-test: ## Run live multi-org fan-out test (requires RAPID7_ORGS_FILE)
	@if [ -z "$$RAPID7_ORGS_FILE" ]; then \
		echo ""; \
		echo "RAPID7_ORGS_FILE is not set."; \
		echo ""; \
		echo "  export RAPID7_ORGS_FILE=~/.rapid7_mcp/orgs.json"; \
		echo "  make local-multi-org-test"; \
		echo ""; \
		echo "That file lists one entry per organization and names where each key lives:"; \
		echo '  {"orgs": [{"label": "lab-a", "key_ref": "R7_KEY_LAB_A", "region": "us"}]}'; \
		echo ""; \
		echo "Each key_ref resolves from the environment, then the macOS Keychain:"; \
		echo "  security add-generic-password -s R7_KEY_LAB_A -a rapid7 -w '<key>'"; \
		exit 1; \
	fi
	@echo "Running live multi-org fan-out against Rapid7 API (orgs file: $$RAPID7_ORGS_FILE)..."
	uv run pytest tests/test_local_multi_org_e2e.py -v -s --tb=short

# ---------------------------------------------------------------------------
# Docker
# ---------------------------------------------------------------------------

docker-build: ## Build the Docker image (UBI Minimal)
	docker build -t rapid7-bulk-export-mcp:$(VERSION) -t rapid7-bulk-export-mcp:latest .

docker-test: ## Test the Docker image (build, run, verify MCP endpoint)
	@echo "Testing UBI Minimal image..."
	@docker build -t rapid7-bulk-export-mcp:test . >/dev/null
	@CONTAINER_ID=$$(docker run -d \
		-p 8001:8000 \
		-e RAPID7_API_KEY=test-key \
		-e RAPID7_REGION=us \
		-v rapid7-test-data:/data \
		--tmpfs /tmp \
		--read-only \
		--security-opt no-new-privileges:true \
		rapid7-bulk-export-mcp:test); \
	echo "Started container: $$CONTAINER_ID"; \
	echo "Waiting for MCP endpoint..."; \
	READY=0; \
	for i in 1 2 3 4 5 6 7 8 9 10; do \
		if curl -s http://localhost:8001/mcp -H "Content-Type: application/json" -H "Accept: application/json, text/event-stream" -d '{"jsonrpc":"2.0","method":"tools/list","id":1}' 2>/dev/null | grep -q '"jsonrpc"'; then \
			READY=1; \
			break; \
		fi; \
		sleep 1; \
	done; \
	if [ $$READY -eq 1 ]; then \
		echo "✓ UBI Minimal MCP endpoint responding"; \
		docker stop $$CONTAINER_ID >/dev/null 2>&1; \
		docker rm $$CONTAINER_ID >/dev/null 2>&1; \
		exit 0; \
	else \
		echo "✗ UBI Minimal MCP endpoint not responding after 10 attempts"; \
		docker logs $$CONTAINER_ID; \
		docker stop $$CONTAINER_ID >/dev/null 2>&1; \
		docker rm $$CONTAINER_ID >/dev/null 2>&1; \
		exit 1; \
	fi


docker-clean: ## Remove test Docker images and volumes
	docker rmi rapid7-bulk-export-mcp:test 2>/dev/null || true
	docker volume rm rapid7-test-data 2>/dev/null || true

# ---------------------------------------------------------------------------
# Packaging
# ---------------------------------------------------------------------------

package-mcpb: ## Build the MCPB bundle
	@command -v mcpb >/dev/null 2>&1 || { echo "mcpb not found -- run: npm install -g @anthropic-ai/mcpb"; exit 1; }
	mcpb pack
	@MCPB=$$(ls *.mcpb 2>/dev/null | head -1); \
	if [ -z "$$MCPB" ]; then echo "ERROR: mcpb pack produced no .mcpb file"; exit 1; fi; \
	echo "Built $$MCPB"

package-skill: ## Zip the agent skill directory
	cd $(SKILL_DIR) && zip -r "$(CURDIR)/rapid7-bulk-export-skill-$(VERSION).zip" .
	@echo "Built rapid7-bulk-export-skill-$(VERSION).zip"

package-wheel: ## Build the server wheel the Claude plugin runs
	uv build --wheel --out-dir dist
	@if [ ! -f "dist/$(WHEEL)" ]; then echo "ERROR: uv build did not produce dist/$(WHEEL)"; exit 1; fi
	@echo "Built dist/$(WHEEL)"

package: package-mcpb package-skill package-wheel ## Build all release artifacts

# ---------------------------------------------------------------------------
# Release (used by CI -- requires GH_TOKEN and gh CLI)
# ---------------------------------------------------------------------------

create-release: ## Upload artifacts to a new GitHub release
	@MCPB=$$(ls *.mcpb 2>/dev/null | head -1); \
	SKILL="rapid7-bulk-export-skill-$(VERSION).zip"; \
	if [ -z "$$MCPB" ]; then echo "ERROR: no .mcpb artifact found -- run make package first"; exit 1; fi; \
	if [ ! -f "$$SKILL" ]; then echo "ERROR: $$SKILL not found -- run make package first"; exit 1; fi; \
	if [ ! -f "dist/$(WHEEL)" ]; then echo "ERROR: dist/$(WHEEL) not found -- run make package first"; exit 1; fi; \
	echo "Creating release v$(VERSION)"; \
	echo "  MCPB:  $$MCPB"; \
	echo "  Skill: $$SKILL"; \
	echo "  Wheel: dist/$(WHEEL)"; \
	gh release create "v$(VERSION)" \
		--title "Release v$(VERSION)" \
		--generate-notes \
		"$$MCPB" \
		"$$SKILL" \
		"dist/$(WHEEL)"

release: check-version package create-release ## Full release: verify, build, and publish

# ---------------------------------------------------------------------------
# Housekeeping
# ---------------------------------------------------------------------------

clean: ## Remove build artifacts
	rm -f *.mcpb rapid7-bulk-export-skill-*.zip
	rm -rf dist
