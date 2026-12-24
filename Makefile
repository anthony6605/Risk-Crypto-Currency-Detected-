# One-word commands for the RiskCoin stack, e.g. `make up` or `make test`.
.PHONY: up up-monitoring up-lake up-spark up-all down ps logs test test-db lint backfill catalog job psql dashboard dbt-setup dbt-build dbt dbt-docs mf mf-validate \
	alerts digest api test-dagster fill-gaps

# Use the project's virtual environment when there is one
PYTHON := $(if $(wildcard venv/bin/python),venv/bin/python,python3)

# The core: prices, Kafka, risk, Dagster, API and dashboard. The extras below are optional.
up:
	docker compose up -d --build

up-monitoring:
	docker compose --profile monitoring up -d --build

up-lake:
	docker compose --profile local-lake up -d --build

up-spark:
	docker compose --profile spark up -d --build

# Every extra. The profiles are named, because "*" would also start the one-off batch job.
up-all:
	docker compose --profile monitoring --profile local-lake --profile spark up -d --build

# Stops the extras too: a plain "docker compose down" leaves services from a profile running
down:
	docker compose --profile "*" down

ps:
	docker compose ps

logs:
	docker compose logs -f producer consumer live-risk

test:
	$(PYTHON) -m pytest -q

# The database tests TRUNCATE the live price and risk tables, so they run against a
# throwaway PostgreSQL container (the same setup as CI), never the real database.
test-db:
	-@docker rm -f riskcoin_test_db > /dev/null 2>&1
	docker run -d --rm --name riskcoin_test_db -p 55432:5432 \
		-e POSTGRES_USER=riskcoin -e POSTGRES_PASSWORD=riskcoin -e POSTGRES_DB=riskcoin_test \
		postgres:18 > /dev/null
	@for i in $$(seq 30); do \
		docker exec riskcoin_test_db pg_isready -q -h 127.0.0.1 -U riskcoin -d riskcoin_test && break; \
		sleep 1; \
	done
	TEST_DATABASE_URL=postgresql+psycopg2://riskcoin:riskcoin@localhost:55432/riskcoin_test \
		$(PYTHON) -m pytest -q tests/test_db_upserts.py tests/test_fill_bar_gaps_db.py; \
		status=$$?; docker stop riskcoin_test_db > /dev/null; exit $$status

# Dagster is only installed in the Docker image, so its tests run there
test-dagster:
	docker build -q -t riskcoin-app .
	docker run --rm riskcoin-app dagster definitions validate -m orchestration.definitions
	docker run --rm riskcoin-app sh -c \
		"pip install -q --root-user-action=ignore -r requirements-dev.txt && pytest -q tests/test_orchestration.py"

lint:
	$(PYTHON) -m ruff check .

# --build: batch is in its own profile, so make up never rebuilds its image
backfill:
	docker compose run --rm --build batch

# Dagster jobs, run now instead of waiting for their schedule (needs the stack running)
DAGSTER_JOB := docker compose exec dagster dagster job execute -m orchestration.definitions -j

catalog:
	$(DAGSTER_JOB) daily_catalog

# Fill holes in the live prices with CoinGecko history (Dagster also runs it every 3 hours)
fill-gaps:
	$(DAGSTER_JOB) fill_bar_gaps

# Any Dagster job, e.g. make job JOB=hourly_dbt
job:
	$(DAGSTER_JOB) $(JOB)

# Risk emails, one run each. They are only printed until SMTP is set up in .env.
alerts:
	$(PYTHON) -m src.jobs.risk_alerts

digest:
	$(PYTHON) -m src.jobs.daily_digest

# Runs the API on your Mac with reload; stop the Docker one first (docker compose stop api)
api:
	$(PYTHON) -m uvicorn app.api:app --port 8010 --reload

# Uses the user and database the postgres container was created with (.env)
psql:
	docker exec -it riskcoin_postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

# macOS; on Linux use xdg-open
dashboard:
	open http://localhost:8501

# dbt (transform/) runs in its own virtualenv, see requirements-dbt.txt. python-dotenv loads
# .env for it the same way the Python code reads it (spaces around = and quotes are fine).
DBT := cd transform && ../.venv-dbt/bin/dotenv -f ../.env run -- ../.venv-dbt/bin/dbt

dbt-setup:
	$(PYTHON) -m venv .venv-dbt
	.venv-dbt/bin/pip install -r requirements-dbt.txt

dbt-build:
	$(DBT) build --profiles-dir .

# Any other dbt command, e.g. make dbt ARGS="source freshness"
dbt:
	$(DBT) $(ARGS) --profiles-dir .

dbt-docs:
	$(DBT) docs generate --profiles-dir .
	$(DBT) docs serve --profiles-dir . --port 8080

# The MetricFlow semantic layer (transform/models/semantic). mf reads the manifest that dbt writes.
MF := cd transform && ../.venv-dbt/bin/dotenv -f ../.env run -- ../.venv-dbt/bin/mf

mf-validate:
	$(DBT) parse --profiles-dir .
	$(MF) validate-configs

# Any metric query, e.g. make mf ARGS="--metrics avg_risk_score --group-by coin__market_cap_tier"
mf:
	$(MF) query $(ARGS)
