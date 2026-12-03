SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
PYTHON ?= python3
VENV ?= .venv
PY := $(VENV)/bin/python
NAMESPACE ?= default
TELEGRAM_SECRET ?= auto-accept-telegram
SECRET_DIR ?= local/telegram
LEGACY_SESSION ?=
CHART := charts/auto-accept-bot
IMAGE ?= localhost/auto-accept-bot:0.1.0
CONTAINER ?= podman

.PHONY: setup test lint-chart render image bootstrap-secret import-secret install-secret
setup:
	$(PYTHON) -m venv "$(VENV)"
	"$(PY)" -m pip install --require-hashes -r requirements.lock

test:
	"$(PY)" -m unittest discover -s tests -v

lint-chart:
	helm lint "$(CHART)"

render:
	helm template auto-accept "$(CHART)"

image:
	$(CONTAINER) build -t "$(IMAGE)" .

bootstrap-secret:
	"$(PY)" -m auto_accept.bootstrap --out "$(SECRET_DIR)"

import-secret:
	test -n "$(LEGACY_SESSION)" || { echo "Set LEGACY_SESSION to a stopped SQLite session"; exit 2; }
	"$(PY)" -m auto_accept.bootstrap --out "$(SECRET_DIR)" --import-session "$(LEGACY_SESSION)"

install-secret:
	kubectl -n "$(NAMESPACE)" create secret generic "$(TELEGRAM_SECRET)" \
	  --from-file=api_id="$(SECRET_DIR)/api_id" --from-file=api_hash="$(SECRET_DIR)/api_hash" \
	  --from-file=session="$(SECRET_DIR)/session" --dry-run=client -o yaml | \
	  kubectl -n "$(NAMESPACE)" apply --server-side --field-manager=auto-accept-bootstrap -f -
