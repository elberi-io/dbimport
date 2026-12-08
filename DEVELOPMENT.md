# Development

This page describes how to set up a local development environment for
DBImport. It is meant for people who work on DBImport itself. To install
DBImport on a cluster, see the
[installation guide](https://dbimport.readthedocs.io/en/latest/install.html).

DBImport only runs on Linux. On Windows, use WSL 2 with an Ubuntu
distribution and keep the repository in the Linux file system (for example
under `~/work`), not under `/mnt/c`.

## Requirements

- Linux, or WSL 2 with Ubuntu 24.04 on Windows
- Docker, with Docker Compose. On WSL 2, Docker Desktop with the WSL
  integration enabled for the Ubuntu distribution
- [uv](https://docs.astral.sh/uv/), for example with
  `curl -LsSf https://astral.sh/uv/install.sh | sh`, then
  `source $HOME/.local/bin/env` or a new shell
- Node.js 22 or later with npm, for the web UI (CI uses 22)
- A C compiler and the Kerberos development headers, needed to build some
  of the Python packages. On Debian and Ubuntu:

  ```bash
  sudo apt-get install -y build-essential libkrb5-dev git curl ca-certificates
  ```

## Python environment

uv installs Python 3.11 if it is not already available, creates the
environment from `uv.lock` and installs DBImport itself (the package
`dbimport` in `src/dbimport`, ADR-0001) in editable mode, with its
console scripts (`dbimport-import`, `dbimport-manage`, ...). The files in
`bin/` are wrappers around the same commands:

```bash
uv sync --locked
uv run python --version
```

## Configuration database

`compose.yaml` starts a MariaDB 11.4 server for development and tests. It
listens on 127.0.0.1:3306 and has a database `DBImport` with the user
`dbimport` and password `dbimport`. These are throwaway values for local
use only. A second database, `DBImport_orm`, is for the schema test (see
"Running the tests"); `tests/fixtures/mariadb-init.sql` creates it when
the server starts on an empty data directory. A server started before
that file existed lacks it: run `docker compose down` and start the
server again.

The server runs with `latin1` as the default character set. With `utf8mb3`
or `utf8mb4`, the schema migrations fail because several primary keys
exceed the InnoDB key length limit of 3072 bytes.

Start the server and wait until it is healthy:

```bash
docker compose up -d --wait
```

`tests/fixtures/dbimport.test.cfg` is a DBImport configuration file that
points at this server. It expects an RSA key pair in
`tests/fixtures/keys/`, which is not part of the repository. Create it once
with:

```bash
mkdir -p tests/fixtures/keys
openssl genrsa -out tests/fixtures/keys/dbimport_private_key.pem 8192
openssl rsa -in tests/fixtures/keys/dbimport_private_key.pem -out tests/fixtures/keys/dbimport_public_key.pem -outform PEM -pubout
```

Point DBImport at the repository and the test configuration, then create
the configuration database schema:

```bash
export DBIMPORT_HOME=$PWD
export DBIMPORT_CONFIGFILE=$PWD/tests/fixtures/dbimport.test.cfg
uv run python bin/setup --createDB
```

Stop the server and delete its data with:

```bash
docker compose down
```

## Changing the configuration database schema

The ORM in `src/dbimport/config_db/config_schema.py` describes the schema
(ADR-0004). The migrations in `src/dbimport/migrations/versions/` start
with one baseline revision, the schema of DBImport 1.00.006 (ADR-0005).
To change the schema, change the ORM first, then generate a revision
against the compose database, with the environment variables of the
section above and the database at the latest revision
(`bin/setup --upgradeDB`):

```bash
uv run alembic revision --autogenerate -m "add the column x to import_tables"
```

Review the generated file before you commit it. Autogenerate does not
see everything: it writes a renamed column as a dropped and an added
one, and does not show AUTO_INCREMENT outside the primary key.
`tests/integration/test_schema.py` then checks that the migrations and
the ORM create the same schema.

## Running the tests

Unit tests (`tests/unit/`) need no database:

```bash
uv run pytest -m "not integration"
```

Integration tests (`tests/integration/`) run against the MariaDB server
from `compose.yaml`. They delete and recreate all tables in the `DBImport`
database, and refuse to run against any host other than 127.0.0.1,
localhost or the host named in the `DBIMPORT_TEST_DB_HOST` environment
variable (used when the tests run in a container on the compose
network). The tests generate their own RSA key pair, so the key pair from
the section above is not needed for them.

`tests/integration/test_schema.py` checks that the ORM in
`src/dbimport/config_db/config_schema.py` creates the same schema as the
migrations: tables and views, columns with their order, types, defaults
and comments, indexes, foreign keys, CHECK constraints and triggers. It
builds the ORM schema in the `DBImport_orm` database. A migration therefore comes with
the matching change in `config_schema.py`.

```bash
docker compose up -d --wait
uv run pytest
```

Known bugs are recorded as expected failures (`xfail`, strict), so a fix
shows up as an unexpected pass and the marker must be removed with it.

### End-to-end tests

End-to-end tests (`tests/e2e/`) run against a local stand-in for a
cluster, so import runs can be tested without one. `compose.e2e.yaml`
defines it: Spark in local mode in a runner container, a Hive metastore
on MySQL, an MIT Kerberos KDC, and an Iceberg warehouse on a shared
Docker volume. The MySQL server also holds the source database, and the
configuration database is a copy of the MariaDB service of
`compose.yaml` without its host port (`extends` with the `!reset` YAML
tag; older Docker Compose versions without it would publish the port;
tested with 5.7.1). `uv run pytest` does not collect these tests; they
run only in the runner, which installs the uv group `e2e` (`pyspark`).

The journeys run DBImport through its console scripts with a
configuration file for this environment: a full import of a MySQL table
into Iceberg, an incremental import that fails part-way (the target
database is missing) and then resumes, and the generation of an Airflow
DAG. Known bugs are recorded as strict `xfail` tests, as elsewhere.

```bash
docker compose -f compose.e2e.yaml up -d --wait --build
docker compose -f compose.e2e.yaml run --rm --build runner
docker compose -f compose.e2e.yaml down -v
```

The first build downloads the base images, Java, `pyspark` and the jars;
the four images take about 8 GB of disk. The services use their own
compose project (`dbimport-e2e`), so they do not touch the database from
`compose.yaml`. The runner needs network access when it runs: it installs
DBImport from the mounted sources with the `uv_build` backend from PyPI.
Hadoop security is off: Kerberos is covered by DBImport's ticket check,
not between Spark and the metastore. Not covered: exports, running a
generated DAG, sqoop, the Hive engine, Glue and S3.

`pyspark`, the Iceberg Spark runtime jar in `tests/e2e/runner/Dockerfile`
and the metastore image are upgraded together: the jar must match the
Spark minor version (Dependabot ignores `pyspark` 4.2 and later until
Iceberg has a runtime for them), and the metastore must still serve the
Hive 2.3 client that comes with Spark (the reason for Hive 4.0.0 is in
`tests/e2e/metastore/Dockerfile`). A newer metastore needs an Iceberg
catalog that does not go through that client, such as the Iceberg REST
catalog that the Hive metastore serves from 4.1.0.

## Checks

CI (`.github/workflows/ci.yaml`) runs these on every pull request. Run them
before you open one:

```bash
uv run ruff format --check
uv run ruff check
uv run mypy
uv run lint-imports
uv run pytest
```

For the web UI, in `ui/`:

```bash
npm ci
npm run lint
npm run build
```

The UI's REST types come from the server's OpenAPI schema in
`ui/openapi.json`: `npm run dev` and `npm run build` first run
`npm run generate-types`, which writes `src/api/schema.d.ts` (not
tracked). After a change to the REST API, regenerate `ui/openapi.json`
(see "Generated files"); the build then shows the UI code that no
longer matches.

`npm run dev` serves the UI with Vite and passes the requests under
`/api` to the REST server named by `VITE_PROXY_TARGET`, for example
`VITE_PROXY_TARGET=https://localhost:5188 npm run dev`.

All Python code is formatted with `ruff format` and checked with one
rule set, `select` in `pyproject.toml` (pycodestyle E4, E7 and E9,
pyflakes, bugbear, logging format, pyupgrade, import sorting with the
`dbimport` package and the tests as first party, PEP 8 naming, invalid
escape sequences, explicit conversions in f-strings, unused `noqa`).
Existing modules that still break some of these rules are listed under
`per-file-ignores`, each with exactly the rule codes it breaks.
`tests/unit/test_ruff_ratchet.py` checks these modules without the
ignores: it fails when a listed code no longer occurs in its module, and
when the number of findings per module and code differs from
`tests/fixtures/ruff_baseline.json`. So a new finding in a listed module
fails too; after you fix old findings, regenerate the baseline (see
below) and remove codes that no longer occur. New modules must pass the
full set, and new names in listed modules follow PEP 8 too, even where
the code around them does not. A known bug
that a rule reports is marked on its line with `noqa` and a `TODO` that
names the issue. import-linter checks the package layering defined in
`pyproject.toml`.

`uv run mypy` checks `tests/` and the typed modules `dbimport.common`
and `dbimport.settings` in strict mode (`files` in
`pyproject.toml`). The other code in `src/dbimport` and the launchers
has almost no type annotations;
`tests/unit/test_mypy_ratchet.py` checks it
(packages and launchers, all function bodies, with the settings of its
override in `pyproject.toml`) and fails when the number of errors per
module and error code differs from `tests/fixtures/mypy_baseline.json`.
New modules must have no errors, and in listed modules the count per
error code must not grow (it compares counts, so a change that fixes one
error and adds another of the same code passes); after fixing old
errors, regenerate the baseline (see below). A change that adds type
hints may raise counts where the new types expose existing type mixes;
its commit message lists each one. A `# type: ignore` must
name the error code. Libraries without type information are listed
under `ignore_missing_imports`.

The commits that only reformatted or renamed code are listed in `.git-blame-ignore-revs`.
GitHub skips them in the blame view; to skip them in `git blame` locally,
run once:

```bash
git config blame.ignoreRevsFile .git-blame-ignore-revs
```

## Generated files

Do not edit these by hand; regenerate them and review the diff:

| File | Command |
|---|---|
| `uv.lock` | `uv lock` (after changing dependencies in `pyproject.toml`) |
| `bin/requirements.txt` | `uv export --locked --no-dev --no-emit-project --format requirements-txt -o bin/requirements.txt` |
| `tests/fixtures/dags/*.py.txt` | `DBIMPORT_UPDATE_EXPECTED_DAGS=1 uv run pytest tests/integration/test_airflow_dag_generation.py` |
| `tests/fixtures/sql/**/*.sql` | `DBIMPORT_UPDATE_EXPECTED_SQL=1 uv run pytest tests/integration/test_*_sql.py` (the SQL DBImport generates; a diff is a change of behaviour) |
| `tests/fixtures/ruff_baseline.json` | `DBIMPORT_UPDATE_RUFF_BASELINE=1 uv run pytest tests/unit/test_ruff_ratchet.py` |
| `tests/fixtures/mypy_baseline.json` | `DBIMPORT_UPDATE_MYPY_BASELINE=1 uv run pytest tests/unit/test_mypy_ratchet.py` |
| `ui/openapi.json` | `DBIMPORT_UPDATE_OPENAPI=1 uv run pytest tests/integration/test_openapi_schema.py` (after a change to the REST API) |
