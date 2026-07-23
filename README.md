# Airflow Docker

Local Apache Airflow 3.3 development environment using Docker Compose (CeleryExecutor, PostgreSQL, Redis).

The project includes:

- `dags/jobs_dag.py` — generates `dag_1`, `dag_2`, and `dag_3` (PostgreSQL table setup and row inserts)
- `dags/packaged_dag.zip` — bundles `trigger_dag` with vendored Python dependencies (not stored in git; build locally)
- `packaged_dag/trigger_dag.py` — source for the packaged DAG (Slack integration, file sensor, cross-DAG triggers)
- `plugins/operators/postgre_sql_count_rows.py` — custom operator used by the jobs DAGs

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine + Compose v2)
- At least 4 GB RAM and 10 GB free disk space for Docker
- Python 3 with `pip` (only needed to build `packaged_dag.zip`)

## Quick start

### 1. Clone the repository

```bash
git clone <repository-url>
cd airflow-docker
```

### 2. Create environment file

Create a `.env` file in the project root:

```bash
cat > .env <<'EOF'
AIRFLOW_UID=501
FERNET_KEY=<generate-a-fernet-key>
EOF
```

On macOS/Linux, set `AIRFLOW_UID` to your user id (`id -u`). On Windows with Docker Desktop, `50000` is usually fine.

Generate a Fernet key:

```bash
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Paste the output as `FERNET_KEY` in `.env`.

### 3. Build the packaged DAG zip

`dags/packaged_dag.zip` is not committed to git because it bundles third-party libraries (~1 MB). Build it locally before starting Airflow — see [Building `packaged_dag.zip`](#building-packaged_dagzip) below.

### 4. Start Airflow

```bash
docker compose up -d
```

Wait until all services are healthy. The web UI is available at:

- **Airflow UI:** http://localhost:8080
- **Adminer (DB browser):** http://localhost:8081

Default login: `airflow` / `airflow`

### 5. Configure Airflow connections

In the Airflow UI go to **Admin → Connections** and add:

#### `postgres_conn`

Used by `dag_1`, `dag_2`, and `dag_3`.

| Field    | Value     |
|----------|-----------|
| Conn Id  | `postgres_conn` |
| Conn Type| `postgres` |
| Host     | `postgres` |
| Schema   | `airflow` |
| Login    | `airflow` |
| Password | `airflow` |
| Port     | `5432` |

#### `slack_conn`

Used by `trigger_dag` (inside the packaged zip).

| Field    | Value     |
|----------|-----------|
| Conn Id  | `slack_conn` |
| Conn Type| `slack` (or `http`) |
| Extra    | `{"token": "xoxb-your-slack-bot-token"}` |

Replace the token with a valid Slack bot token. The DAG posts to a hard-coded channel id in `packaged_dag/trigger_dag.py`.

### 6. (Optional) Configure Airflow variables

`trigger_dag` watches for a trigger file. By default it looks for `/opt/airflow/data/run.txt`.

To override the directory, create an Airflow variable:

- **Key:** `run_rel_docker_path_variable`
- **Value:** `/opt/airflow/data` (or another path inside the container)

### 7. Run the DAGs

1. Unpause `trigger_dag`, `dag_1`, `dag_2`, and `dag_3` in the UI.
2. Create the trigger file on the host (mounted into the container as `/opt/airflow/data`):

   ```bash
   touch data/run.txt
   ```

3. Trigger `trigger_dag` manually, or wait for the file sensor to pick up `run.txt`.

**What happens:**

- `trigger_dag` detects `run.txt`, triggers `dag_1`, waits for it to finish, cleans up the file, and sends a Slack message.
- `dag_1` / `dag_2` / `dag_3` create PostgreSQL tables (if missing), insert a row, count rows, and push an XCom message.

## Building `packaged_dag.zip`

Airflow can load DAGs directly from a zip archive. The `trigger_dag` DAG depends on `slack_sdk`, which is not included in the base Airflow Docker image. Instead of installing it into the container, the dependency is vendored into the zip alongside the DAG file.

The source DAG lives in git at `packaged_dag/trigger_dag.py`. The vendored libraries under `packaged_dag/` (everything except `trigger_dag.py`) are gitignored.

### Build steps

From the project root:

```bash
# 1. Install slack_sdk into packaged_dag/ (keeps trigger_dag.py in place)
pip install slack_sdk==3.43.0 --target packaged_dag --upgrade

# 2. Create the zip in dags/ (Airflow scans this folder)
cd packaged_dag
zip -r ../dags/packaged_dag.zip .
cd ..
```

After rebuilding, restart the DAG processor or wait for the next scan cycle. You should see `trigger_dag` appear in the UI.

### Clean rebuild

If you need a fresh bundle, remove vendored packages first (keep the DAG source):

```bash
find packaged_dag -mindepth 1 ! -name 'trigger_dag.py' -exec rm -rf {} +

pip install slack_sdk==3.43.0 --target packaged_dag --upgrade
cd packaged_dag && zip -r ../dags/packaged_dag.zip . && cd ..
```

### What goes inside the zip

The archive root must contain:

- `trigger_dag.py` — the DAG definition
- `slack_sdk/` — vendored library
- `slack/` — compatibility shim installed with `slack_sdk`
- `slack_sdk-3.43.0.dist-info/` — package metadata

Airflow extracts and imports DAG files from the zip; bundled libraries are available on `sys.path` for that DAG.

## Project layout

```
.
├── dags/
│   ├── jobs_dag.py          # dag_1, dag_2, dag_3
│   └── packaged_dag.zip     # built locally, not in git
├── packaged_dag/
│   └── trigger_dag.py       # source for the packaged DAG
├── plugins/
│   └── operators/           # custom Airflow operators
├── data/                    # shared volume for trigger files (gitignored)
├── config/                  # airflow.cfg (created on first run)
├── logs/                    # task logs (gitignored)
├── docker-compose.yaml
├── .env                     # local secrets and UID (gitignored)
└── pyproject.toml           # ruff lint/format config
```

## Useful commands

```bash
# Start in foreground (see logs)
docker compose up

# Stop services
docker compose down

# Stop and remove database volume (full reset)
docker compose down -v

# View logs for a service
docker compose logs -f airflow-scheduler

# Run Airflow CLI (debug profile)
docker compose --profile debug run --rm airflow-cli dags list
```

## Development

Pre-commit hooks run ruff linting/formatting and block files larger than 500 KB (which is why `packaged_dag.zip` stays out of git):

```bash
pip install pre-commit
pre-commit install
pre-commit run --all-files
```

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `trigger_dag` missing in UI | Build `dags/packaged_dag.zip` and check DAG processor logs |
| Permission errors in `logs/` or `dags/` | Set `AIRFLOW_UID=$(id -u)` in `.env`, then `docker compose down && docker compose up -d` |
| `postgres_conn` failures | Verify the connection host is `postgres` (Docker service name), not `localhost` |
| File sensor never triggers | Ensure `data/run.txt` exists on the host and the path matches the Airflow variable (default: `/opt/airflow/data/run.txt`) |
| Slack task fails | Check `slack_conn` extra JSON contains a valid bot token with `chat:write` scope |
