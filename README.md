# Airflow Docker

Local Apache Airflow 3.3 environment with Docker Compose (CeleryExecutor, PostgreSQL, Redis, HashiCorp Vault).

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine + Compose v2)
- Python 3 with `pip`

## Setup

### 1. Clone the repository

```bash
git clone <repository-url>
cd airflow-docker
```

### 2. Create `.env`

Generate a Fernet key:

```bash
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Create `.env` in the project root:
#I'm aware it's stupid to put such instructions in README but it's nothing important.

```
AIRFLOW_UID=501
FERNET_KEY=<paste-generated-key-here>
VAULT_TOKEN=ZyrP7NtNw0hbLUqu7N3IlTdO
_PIP_ADDITIONAL_REQUIREMENTS=apache-airflow-providers-hashicorp
```

Set `AIRFLOW_UID` to the output of `id -u` on macOS/Linux, or `50000` on Windows.

### 3. Build `packaged_dag.zip`

This file is not in git. It bundles `trigger_dag` with the `slack_sdk` library.

```bash
pip install slack_sdk==3.43.0 --target packaged_dag --upgrade
cd packaged_dag && zip -r ../dags/packaged_dag.zip . && cd ..
```

### 4. Start the stack

```bash
docker compose up -d
```

The first start can take a few minutes while Airflow installs the HashiCorp provider.

Open http://localhost:8080 and log in with `airflow` / `airflow`.

Check that services are up:

```bash
docker compose ps
```

### 5. Configure Vault (Slack token)

`trigger_dag` reads the Slack token from Vault via `Variable.get("slack_token")`.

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

### 6. Add the Postgres connection in Airflow

The jobs DAGs (`dag_1`, `dag_2`, `dag_3`) use a connection stored in Airflow, not in Vault.

In the UI go to **Admin → Connections → Add** and create:

| Field     | Value           |
|-----------|-----------------|
| Conn Id   | `postgres_conn` |
| Conn Type | `postgres`      |
| Host      | `postgres`      |
| Schema    | `airflow`       |
| Login     | `airflow`       |
| Password  | `airflow`       |
| Port      | `5432`          |

### 7. Run the DAGs

1. In the Airflow UI, unpause `trigger_dag`, `dag_1`, `dag_2`, and `dag_3`.
2. Create the trigger file:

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
| `trigger_dag` missing in the UI | Rebuild `packaged_dag.zip` (step 3) |
| `Variable slack_token does not exist` | Run Vault setup (step 5) |
| `postgres_conn` errors | Create the connection in the Airflow UI (step 6); host must be `postgres`, not `localhost` |
| Permission errors in `logs/` or `dags/` | Set `AIRFLOW_UID=$(id -u)` in `.env`, then `docker compose down && docker compose up -d` |
| Vault secrets gone after restart | Dev-mode Vault is in-memory — re-run step 5 |
