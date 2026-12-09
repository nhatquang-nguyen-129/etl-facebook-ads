# DAGs for Facebook Ads

## Purpose

- Execute Facebook Ads DAGs using **predefined runtime configurations**

- Resolve **execution time window** indirectly via `main.py` instead of `--start_date` and `--end_date` via argparse

- Designed primarily for **production deployment** on Cloud Run

- Automatically load **required secrets** from Google Secret Manager

- Dispatch execution to the **DAG orchestrator** without exposing manual entrypoints

---

## Execution

### Runtime Contract

- The following environment variables `COMPANY`, `PROJECT`, `DEPARTMENT` and `ACCOUNT` must be provided

- The DAGS execution time logic is controlled externally by `main.py` with predefined runtime modes

- The resolved execution context is then passed to `dags_facebook_ads`

---

### Orchestration Flow

- `dags_facebook_ads` runs `dags_campaign_insights` and `dags_ad_insights` in parallel with `ThreadPoolExecutor(max_workers=2)`

- Each child DAG runs insights day by day (extract → transform → load) with a 60-second cooldown between dates

- Insights are retried up to 3 attempts with 60 then 90 seconds wait, only when the error has `retryable=True`

- `dags_campaign_insights` then loads campaign metadata from collected `campaign_id` and runs `dbt build --select tag:campaign`

- `dags_ad_insights` then loads ad metadata, ad creative, adset metadata and campaign metadata in that order and runs `dbt build --select tag:ad`

- Metadata is retried up to 3 attempts for temporary failed IDs only; the child DAG stops when no metadata row can be extracted

- A child DAG stops early without running dbt when the whole date range returns no insights

---

### Secret Management

- `main.py` initializes Google Secret Manager client to resolve required secrets

- `main.py` retrieves `secret_account_id` from `{COMPANY}_secret_{DEPARTMENT}_facebook_account_id_{ACCOUNT}`

- `main.py` retrieves `secret_account_name` from `projects/{PROJECT}/secrets/{secret_account_id}/versions/latest`

- `main.py` retrieves `secret_token_id` from `{COMPANY}_secret_all_facebook_token_access_user`

- `main.py` retrieves `secret_token_name` from `projects/{PROJECT}/secrets/{secret_token_id}/versions/latest`

---

### Production Deployment

- This runtime is intended to run inside `Cloud Run` and triggered by `Cloud Scheduler`

- This runtime is technically possible for local execution but not recommended

- For manual historical reprocessing, use the `Backfill` module instead

- Run DAGs for specific `MODE` using CLI
```bash
$env:PROJECT="your-gcp-project"
$env:COMPANY="your-company-in-short"
$env:DEPARTMENT="your-department"
$env:ACCOUNT="your-account"
$env:MODE="your-time-window"

python main.py
```