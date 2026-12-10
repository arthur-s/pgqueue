.PHONY: up down reset-vol venv install config init-db reset-db test lint run-smoke run-demo run-1h

PYTHON ?= python3
VENV ?= .venv
BIN := $(VENV)/bin

up:
	docker compose up -d

down:
	docker compose down

reset-vol:
	docker compose down -v

venv:
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --upgrade pip
	$(BIN)/pip install -e ".[dev]"

install: venv

config:
	$(BIN)/pgqueue config

init-db:
	$(BIN)/pgqueue db init

reset-db:
	$(BIN)/pgqueue db reset

test:
	$(BIN)/pytest -v

lint:
	$(BIN)/ruff check src tests

run-smoke:
	$(BIN)/pgqueue run --profile smoke-2m

run-demo:
	$(BIN)/pgqueue run --profile demo-10m

run-1h:
	$(BIN)/pgqueue run --profile soak-1h
