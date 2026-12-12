# Makefile for AWS ELT Portfolio Project
# Common commands for local development

.PHONY: help up down logs restart test-unit test-integration lint format clean init-connections init-variables init-airflow-config

# Prefer the Compose plugin, with a fallback for installations exposing docker-compose.
DOCKER_COMPOSE ?= $(shell if docker compose version >/dev/null 2>&1; then printf 'docker compose'; else printf 'docker-compose'; fi)

# Default target
help:
	@echo "AWS ELT Portfolio Project - Available commands:"
	@echo ""
	@echo "  make up              - Build and start all services (Airflow, Postgres)"
	@echo "  make down            - Stop all services"
	@echo "  make logs            - Follow logs from all services"
	@echo "  make restart         - Restart all services"
	@echo "  make test-unit       - Run unit tests"
	@echo "  make test-integration - Run integration tests (requires services running)"
	@echo "  make lint            - Run linters (ruff, mypy)"
	@echo "  make format          - Auto-format code with ruff"
	@echo "  make clean           - Remove containers, volumes, and virtual env"
	@echo "  make airflow-cli     - Run Airflow CLI command (usage: make airflow-cli CMD='dags list')"
	@echo "  make init-connections - Initialize Airflow connections from config"
	@echo "  make init-variables   - Initialize Airflow Variables from config"
	@echo "  make init-airflow-config - Initialize connections and Variables"
	@echo ""

# Start all services
up:
	$(DOCKER_COMPOSE) build airflow-webserver
	$(DOCKER_COMPOSE) up -d --no-build
	@echo ""
	@echo "Services starting... Airflow UI will be available at http://localhost:18080"
	@echo "Configure local credentials in .env (see .env.example)"

# Stop all services
down:
	$(DOCKER_COMPOSE) down

# Follow logs
logs:
	$(DOCKER_COMPOSE) logs -f

# Restart services
restart:
	$(DOCKER_COMPOSE) restart

# Run unit tests
test-unit:
	uv run pytest tests/unit -v --tb=short

# Run integration tests (requires services running)
test-integration:
	uv run pytest tests/integration -v --tb=short

# Run all tests
test: test-unit test-integration

# Lint code
lint:
	uv run ruff check .
	uv run mypy .

# Format code
format:
	uv run ruff check --fix .
	uv run ruff format .

# Clean everything
clean:
	$(DOCKER_COMPOSE) down -v
	rm -rf .venv
	rm -rf __pycache__
	rm -rf .pytest_cache
	rm -rf .mypy_cache
	rm -rf .ruff_cache
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true

# Run Airflow CLI command
# Usage: make airflow-cli CMD="dags list"
airflow-cli:
	$(DOCKER_COMPOSE) exec airflow-webserver airflow $(CMD)

# Initialize Airflow connections from config/connections.yaml
init-connections:
	$(DOCKER_COMPOSE) exec airflow-webserver python /opt/airflow/scripts/init_connections.py

init-variables:
	$(DOCKER_COMPOSE) exec airflow-webserver python /opt/airflow/scripts/init_variables.py

init-airflow-config: init-connections init-variables

# Build custom Airflow image
build:
	$(DOCKER_COMPOSE) build airflow-webserver

# Show status of services
status:
	$(DOCKER_COMPOSE) ps

# Open Airflow UI in browser (macOS)
open-ui:
	open http://localhost:18080