# Airflow Docker

Local Apache Airflow 3.3 environment with Docker Compose (CeleryExecutor, PostgreSQL, Redis, HashiCorp Vault).

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine + Compose v2)
- Python 3 (only used locally to build `packaged_dag.zip`; Airflow itself runs in Docker)
- A [Slack app](https://api.slack.com/apps) with a bot token (`xoxb-...`) — needed for `trigger_dag` to send messages (requires `chat:write` scope)

## Setup

### 1. Clone the repository

```bash
git clone <repository-url>
cd airflow-docker
```

### 2. Create `.env`

Generate a Fernet key:

```bash
python3 -c "import os, base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Create `.env` in the project root:

```
AIRFLOW_UID=501
FERNET_KEY=<paste-generated-key-here>
VAULT_TOKEN=ZyrP7NtNw0hbLUqu7N3IlTdO
_PIP_ADDITIONAL_REQUIREMENTS=apache-airflow-providers-hashicorp
```

Set `AIRFLOW_UID` to the output of `id -u` on macOS/Linux, or `50000` on Windows.

### 3. Build `packaged_dag.zip`

This file is not in git. It bundles `trigger_dag` with the `slack_sdk` library.

Create a local venv so `pip` is always available (`.venv` is gitignored):

```bash
python3 -m venv .venv
.venv/bin/pip install slack_sdk==3.43.0 --target packaged_dag --upgrade
cd packaged_dag && zip -r ../dags/packaged_dag.zip . && cd ..
```

On Windows, use `.venv\Scripts\pip` instead of `.venv/bin/pip`.

Verify the zip contains `slack_sdk` (not just `trigger_dag.py`):

```bash
unzip -l dags/packaged_dag.zip | grep slack_sdk
```

If that grep prints nothing, the `pip install` step failed — fix it before continuing.

### 4. Start the stack

```bash
docker compose up -d
```

The first start can take a few minutes while Airflow installs the HashiCorp provider.

Check that services are up:

```bash
docker compose ps
```

### 5. Configure Vault (Slack token)

`trigger_dag` reads the Slack token via `Variable.get("slack_token")`. With the Vault secrets backend enabled, Airflow checks Vault first, then falls back to the UI database — but the Slack token should live in Vault.

Vault runs in dev mode — secrets are lost when the Vault container is recreated. Repeat this step after `docker compose down`.

```bash
export VAULT_ADDR=http://127.0.0.1:8200
export VAULT_TOKEN=ZyrP7NtNw0hbLUqu7N3IlTdO

docker compose exec -e VAULT_ADDR -e VAULT_TOKEN vault \
  vault secrets enable -path=airflow -version=2 kv

docker compose exec -e VAULT_ADDR -e VAULT_TOKEN vault \
  vault kv put airflow/variables/slack_token value="xoxb-your-slack-bot-token"
```

Replace `xoxb-your-slack-bot-token` with a real Slack bot token.

### 6. Configure Airflow (connection and variable)

Open the Airflow UI at http://localhost:8080 and log in with `airflow` / `airflow`.

#### Postgres connection

The jobs DAGs (`dag_1`, `dag_2`, `dag_3`) use a connection stored in the UI, not in Vault.

Go to **Admin → Connections → Add** and create:

| Field     | Value           |
|-----------|-----------------|
| Conn Id   | `postgres_conn` |
| Conn Type | `postgres`      |
| Host      | `postgres`      |
| Schema    | `airflow`       |
| Login     | `airflow`       |
| Password  | `airflow`       |
| Port      | `5432`          |

#### Trigger file path variable

`trigger_dag` watches for `run.txt` in a directory configured by this variable. Set it in the UI under **Admin → Variables → Add**:

| Field | Value |
|-------|-------|
| Key   | `run_rel_docker_path_variable` |
| Val   | `/opt/airflow/data` |

Use the directory path only (not `run.txt`) — the DAG appends the filename itself. Without this variable, the file sensor looks in the wrong place.

### 7. Run the DAGs

1. In the Airflow UI, unpause `trigger_dag`, `dag_1`, `dag_2`, and `dag_3`.
2. Create the trigger file (maps to `/opt/airflow/data/run.txt` in the container when the variable above is set):

   ```bash
   touch data/run.txt
   ```

3. Trigger `trigger_dag` manually from the UI.

`trigger_dag` waits for `run.txt`, triggers `dag_1`, waits for it to finish, removes the file, and sends a Slack message.

## Stop and reset

```bash
docker compose down       # stop services
docker compose down -v    # stop and delete the database volume
```

After a full restart, repeat step 5 to reload the Slack token in Vault.

## Troubleshooting

| Problem | What to do |
|---------|------------|
| `trigger_dag` missing in the UI | Rebuild `packaged_dag.zip` (step 3); confirm zip contains `slack_sdk` |
| `Variable slack_token does not exist` | Run Vault setup (step 5) |
| `postgres_conn` errors | Create the connection in the Airflow UI (step 6); host must be `postgres`, not `localhost` |
| Permission errors in `logs/` or `dags/` | Set `AIRFLOW_UID=$(id -u)` in `.env`, then `docker compose down && docker compose up -d` |
| File sensor never triggers | Set `run_rel_docker_path_variable` to `/opt/airflow/data` in the UI (step 6) and run `touch data/run.txt` |
| Vault secrets gone after restart | Dev-mode Vault is in-memory — re-run step 5 |
