UV ?= uv
export UV_CACHE_DIR ?= $(CURDIR)/.uv-cache

.PHONY: help setup check lint fmt fmt-check types test

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## / — /'

setup: ## Install from the lockfile
	$(UV) sync --frozen

check: fmt-check lint types test ## Everything CI runs

fmt-check: ## Fail if formatting is needed
	$(UV) run ruff format --check .

lint: ## Lint
	$(UV) run ruff check .

fmt: ## Format
	$(UV) run ruff format .

types: ## Type-check
	$(UV) run pyright

test: ## Tests
	$(UV) run pytest -q
