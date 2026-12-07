# PM2.5 Forecasting Deployment Handoff

**Prepared:** 2026-12-07  
**Branch reviewed:** `feat/discovery`  
**Scope:** Handoff documentation only. No deployment, cloud connection, credential configuration, staging, commit, or push was performed.

## 1. Project overview

This repository contains an experimental hourly PM2.5 forecasting demonstration for Mumbai, Thane, and Panvel. The baseline is a Scikit-learn `LinearRegression` model using target-time calendar features, location ID, and forecast horizon (1–24 hours). Its purpose is to demonstrate a reproducible local ML workflow. It is not a validated air-quality forecasting service.

### Components and current data flow

```mermaid
flowchart LR
    OM[Open-Meteo Air Quality API]
    DL[training_data.py]
    CSV[data/training/pm25_hourly.csv]
    TR[train.py / modeling.py]
    ART[Joblib artifact and metadata]
    INF[predict.py]
    LOCAL[Local prediction CSV]
    SB[(Supabase model_registry and pm25_predictions)]
    PF[Local Prefect flow wrappers]
    UI[Streamlit application]

    OM -->|hourly CAMS PM2.5| DL --> CSV --> TR --> ART --> INF --> LOCAL
    INF -.->|Optional server-side write; not externally tested| SB
    PF -.->|Invokes training code| TR
    PF -.->|Invokes prediction code| INF
    SB -.->|No deployed read path exists| UI
```

The implemented training command fetches the Air Quality API directly and saves a local CSV snapshot. It does not ingest observations into Supabase or read the training data from Supabase. The Prefect module currently wraps model training and prediction as callable local flows; it does not define deployments, work pools, or schedules. The Supabase SQL migration and REST repository exist, but no remote Supabase operation has been verified. There is no Streamlit application in this repository yet.

The intended deployed architecture can add scheduled ingestion into Supabase, training/model registration, scheduled predictions written as forecast vintages, and a Streamlit reader. Those connections and deployment components remain receiving-team work.

## 2. Current implementation status

### Implemented and locally tested

- `uv` project configuration, lockfile, and local virtual environment.
- Historical PM2.5 CSV snapshot for the assessed interval, with 2,160 hourly rows for each of the three locations (6,480 rows total).
- Validation for missing values, hourly continuity, and duplicate location/timestamps.
- Supervised examples for horizons 1–24, deterministic calendar features, location categorical encoding, and forecast-horizon input.
- Scikit-learn preprocessing/training pipeline and chronological train/test split with a 24-hour issue-time purge.
- Versioned Joblib model artifacts and metadata.
- Local inference that creates 24 predictions per location, preserves issue and target timestamps, and checks the model artifact SHA-256.
- Mocked Supabase upsert behavior and unit tests.

The existing test suite was run during this handoff review: **13 tests passed**. Ruff and `uv lock --check` passed in the previous implementation verification.

### Implemented but not tested against external services

- A downloader for Open-Meteo historical PM2.5 is present. The checked-in snapshot was obtained from the public endpoint during implementation, but this handoff did not make a new external request.
- Supabase model registration and prediction upsert code, plus a SQL migration, are present. No Supabase project credentials are configured, the migration has not been applied, and no real write/read/permissions test has been performed.
- Prefect flow functions are present. Cloud connectivity, a local worker, work pool, deployment, schedule, retries under orchestration, and persisted Prefect run IDs have not been verified.

### Not implemented or awaiting deployment

- Streamlit pages/application and Streamlit hosting.
- Production ingestion/backfill flows that persist Open-Meteo data to Supabase.
- Supabase-backed training-data retrieval.
- Prefect Cloud workspace, worker, deployment definitions, and schedules.
- Applying the migration to an actual Supabase project and exposing the `pm25` schema to its API.
- Actual remote model registration and prediction persistence.
- Cloud secret-store integration and production runtime configuration.

## 3. Repository structure

| Path | Purpose |
|---|---|
| `src/pm25_forecast/feature_discovery.py` | Open-Meteo feature discovery, diagnostics, and availability report generation. |
| `src/pm25_forecast/training_data.py` | Fetches, validates, and reads the hourly PM2.5 CSV snapshot. |
| `src/pm25_forecast/features.py` | Calendar features and supervised issue/horizon examples. |
| `src/pm25_forecast/modeling.py` | Scikit-learn pipeline, chronological split, metrics, and artifact creation. |
| `src/pm25_forecast/train.py` | Training entry point, model registration when credentials are present, and evaluation report. |
| `src/pm25_forecast/predict.py` | Artifact validation, 72-row local forecast generation, and optional Supabase persistence. |
| `src/pm25_forecast/supabase_repository.py` | Supabase model registry and prediction upsert client. |
| `src/pm25_forecast/flows.py` | Callable Prefect training and prediction flows. |
| `src/pm25_forecast/settings.py` | Root-relative `.env` loading and Pydantic settings. |
| `data/feature_discovery/` | Live feature availability JSON, request log, and location/API diagnostics. |
| `data/training/pm25_hourly.csv` | Reproducible 90-day Open-Meteo PM2.5 training snapshot; contains public-source estimates. |
| `data/predictions/` | Local generated prediction output; excluded by `.gitignore`. |
| `artifacts/models/pm25_linear/` | Versioned Joblib models and metadata. `v002` is the reported final split. |
| `docs/FEATURE_AVAILABILITY.md` | Feature discovery matrix, evidence, caveats, and candidate decisions. |
| `docs/MODEL_EVALUATION.md` | Held-out metrics overall, by location, and by horizon. |
| `supabase/migrations/` | Version-controlled SQL for locations, model registry, and predictions. |
| `tests/` | Feature discovery, model pipeline, and mocked Supabase tests. |
| `pyproject.toml`, `uv.lock` | Project metadata, direct dependencies, and locked dependency graph. |
| `.env.example`, `.gitignore` | Safe configuration template and local/secret/generated-file exclusions. |

### Changeset review notes

At review time, no changes were staged. There were three modified tracked files and the implementation/handoff inputs listed above were untracked. The local `.env` was ignored by `.gitignore` and contained no non-empty credential fields. `.env.example` contains names/placeholders only and is not ignored.

The CSV is a roughly 1 MB public-source training snapshot intentionally referenced by the model metadata and README for reproducibility. The receiving team should confirm that repository policy permits checking in this generated dataset; it is not a ground-monitor dataset. The model files are small and intentionally versioned. `pm25_linear_v002` is the recommended artifact. `v001` is an earlier iteration whose metadata reports a 24-hour purge boundary that does not match its recorded train issue end; do not deploy or use v001 for acceptance.

Ignored local files include `.env`, `.venv/`, Python bytecode/cache directories, pytest/Ruff caches, logs, local database files, and `data/predictions/`. Do not add `.env`, credentials, runtime caches, or local prediction output to a commit.

## 4. Environment configuration

`.env.example` is the safe template. Copy it to `.env` for local work. The ignored `.env` currently contains blank integration credentials. **Never put actual values in this document, Git, logs, Streamlit client code, or a public issue.** For deployment, use the platform secret manager.

| Variable | Purpose / status |
|---|---|
| `SUPABASE_URL` | Supabase project URL. Required by the current Supabase SDK client. |
| `SUPABASE_SERVICE_ROLE_KEY` | Server-side key for model registration and prediction upsert. Keep private; never expose to a browser. |
| `SUPABASE_ANON_KEY` | Placeholder for a future client-side/public-key use; not used by current code. |
| `SUPABASE_DB_URL` | Placeholder for direct PostgreSQL tooling; current implementation uses the Supabase SDK and does not consume it. |
| `PREFECT_API_URL` | Prefect API endpoint; set to the workspace API URL for Prefect Cloud, or the local server URL for a local worker. |
| `PREFECT_API_KEY` | Prefect Cloud authentication key. Usually unnecessary for a local server. |
| `APP_ENV` | Environment label; defaults to `local`. |
| `APP_TIMEZONE` | Display/business timezone; defaults to `Asia/Kolkata`. |
| `LOG_LEVEL` | Intended logging level; current flow code does not configure a project-wide logging system from it. |
| `STREAMLIT_SERVER_PORT` | Optional Streamlit server setting; no Streamlit app is implemented. |
| `STREAMLIT_SERVER_HEADLESS` | Optional Streamlit server setting; no Streamlit app is implemented. |

Current Pydantic settings load `.env` from the repository root. Prefect and Streamlit also recognize their standard environment settings when those packages/apps are run. There is no separate Streamlit credential variable in this repository; the future app's data access and deployment secrets still need design.

## 5. Local setup and execution

Use PowerShell from the repository root. These commands use only the local environment and public Open-Meteo download step; commands that access Supabase are explicitly separated below.

```powershell
uv venv
uv sync
Copy-Item .env.example .env
```

If `.env` already exists, do not overwrite it with the copy command; retain the local file and fill only the needed blank values. To activate the environment interactively:

```powershell
.\.venv\Scripts\Activate.ps1
```

Using `uv run` does not require manual activation.

Run tests and lint:

```powershell
uv run pytest
uv run ruff check src tests
uv lock --check
```

Fetch the historical data snapshot (this command contacts Open-Meteo):

```powershell
uv run python -m pm25_forecast.training_data --start-date 2026-09-07 --end-date 2026-12-05
```

Train and write a new versioned artifact plus `docs/MODEL_EVALUATION.md`:

```powershell
uv run python -m pm25_forecast.train
```

Generate 72 local predictions without Supabase:

```powershell
$latest = Get-ChildItem artifacts\models\pm25_linear -Directory | Sort-Object Name -Descending | Select-Object -First 1
uv run python -m pm25_forecast.predict --artifact-dir $latest.FullName --skip-supabase
```

Invoke the local Prefect flow functions:

```powershell
uv run python -c "from pm25_forecast.flows import model_training_flow; model_training_flow()"
$latest = Get-ChildItem artifacts\models\pm25_linear -Directory | Sort-Object Name -Descending | Select-Object -First 1
uv run python -c "from pm25_forecast.flows import pm25_prediction_flow; pm25_prediction_flow(r'$($latest.FullName)')"
```

These are callable local flows only. There is no Streamlit start command because no Streamlit entry point/page exists. There is also no configured Prefect deployment or worker command in the repository.

## 6. Deployment responsibilities and prerequisites

The receiving team should complete and verify these steps in the target accounts; none are presumed complete.

### Prefect

- Create/identify the Prefect Cloud workspace and service identity; configure `PREFECT_API_URL` and `PREFECT_API_KEY` in the deployment secret store.
- Decide Process worker versus a supported hosted worker type, create a work pool, provision the environment from `uv.lock`, and ensure code and model artifacts are available to that worker.
- Create deployments for training and prediction only after confirming the flow functions and artifact path. Configure schedules, concurrency, timeout, retries, and monitoring; no schedules are defined here.
- Register a successful flow run and verify that `prefect_flow_run_id` is saved with forecast rows.

### Supabase

- Create/select a project and apply `supabase/migrations/202612070001_pm25_model_predictions.sql` using the team's approved migration process.
- Verify the three location seed rows, table/index constraints, role grants, and migration idempotency in a non-production environment.
- Expose the `pm25` schema in Supabase API settings for PostgREST access. Confirm `service_role` can access it and browser/public roles cannot write sensitive tables.
- Store `SUPABASE_URL` and `SUPABASE_SERVICE_ROLE_KEY` in the server-side secret manager. Do not put the service-role key in Streamlit client/browser configuration.
- With approved credentials and the migration in place, run training once to register the artifact, then run prediction without `--skip-supabase`; verify 72 distinct rows, correct model FK, timestamps, and idempotent forecast-vintage upsert.
- Decide how local artifact paths will be distributed to cloud workers. Current `artifact_uri` is a local path; use shared storage or an artifact deployment mechanism before remote execution.

### Streamlit

- A Streamlit application is not implemented. The receiving team must decide whether to complete the UI before hosting it.
- If implemented, host the app, configure its server settings/secrets, and grant only the minimum required read access. Keep the Supabase service-role key server-side and never bundle it into browser code.

### Acceptance evidence

- Preserve migration output, Prefect deployment/run details, Supabase validation evidence, prediction row counts, and sanitized logs. Do not store secrets in evidence.

## 7. Model and data limitations

The final reported model is `pm25_linear_v002`, trained from the 90-day hourly snapshot. It uses calendar/time, location, and horizon only. The held-out test set has 30,276 supervised rows.

| Metric | Linear regression | Persistence |
|---|---:|---:|
| MAE (μg/m³) | 26.57 | 19.61 |
| RMSE (μg/m³) | 33.77 | 26.27 |
| R² | -0.956 | -0.183 |

The linear model underperforms the persistence baseline on all three metrics. The result is evidence that the pipeline ran, not evidence of forecasting utility. No model selection or parameter tuning was performed.

The source values are Open-Meteo CAMS grid estimates, not regulatory monitoring station measurements. The historical API response does not establish what PM2.5 value would have been available in real time at every simulated issue timestamp. Do not use these metrics as regulatory or operational performance claims.

## 8. Outstanding risks and known limitations

- **Historical forecast vintage:** Weather candidates were discovered in the Historical Forecast API but the training model does not use them. The continuous historical series does not by itself establish that each value reproduces the forecast vintage available at a past issue time.
- **Pollutant freshness:** No pollutant lag is used in v002. Availability, source latency, and maximum staleness of issue-time pollutant context remain unresolved.
- **Model performance:** Negative R² and worse MAE/RMSE than persistence indicate poor held-out performance. The baseline should not be deployed as a trusted public forecast without additional evaluation and an explicit product decision.
- **Data semantics:** Air Quality API history is modeled CAMS data; historic values are not verified as contemporaneously available observations.
- **Supabase integration tests:** Current tests use a fake client. Migration application, API schema exposure, authorization, actual upsert, foreign-key behavior, and remote idempotency remain untested.
- **Prefect integration tests:** Flow functions exist, but Cloud authentication, worker environment, deployment packaging, schedules, retries, and run logging have not been exercised.
- **Streamlit:** No app, read queries, auth model, or hosting settings are implemented.
- **Artifact version:** `v001` is an earlier run and has inconsistent purge-boundary metadata. `v002` is the reported artifact; the receiving team should retain or exclude v001 deliberately and avoid selecting it as active.
- **Generated training data:** Confirm repository/data-retention policy permits committing the 90-day public-source CSV. It supports reproducibility, but a deployment may instead fetch from the source or a governed data store.

## 9. Handoff acceptance checklist

- [ ] Confirm the reviewed working-tree files intended for handoff are staged by the repository owner; exclude `.env`, credentials, caches, and local prediction output.
- [ ] Decide whether to retain the historical `v001` artifact and the generated training CSV in Git.
- [ ] Confirm the `v002` artifact checksum against its metadata and make it available to the chosen worker.
- [ ] Configure production secrets in the approved secret manager; verify no secret entered Git history or logs.
- [ ] Apply the SQL migration in the target Supabase project and verify schema exposure, grants, constraints, seed locations, and service-role access.
- [ ] Run model registration and confirm the expected active model version and checksum.
- [ ] Run one prediction flow and verify 72 hourly forecasts (3 locations × 24 horizons), issue/target timestamps, version, flow-run ID, and status.
- [ ] Verify repeat-run upserts preserve forecast vintages and do not overwrite a different prediction run.
- [ ] Deploy Prefect worker/deployments/schedules and verify observability, retry behavior, and failure alerts.
- [ ] Decide whether to implement Streamlit; if so, verify read-only access and that no service-role key reaches the client.
- [ ] Review the model's underperformance and source limitations; approve or reject any operational use explicitly.
- [ ] Record external integration tests and deployment evidence without including secrets.
