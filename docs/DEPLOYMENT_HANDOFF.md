# PM2.5 Forecasting Deployment Handoff

**Updated:** 2026-12-10
**Branch reviewed:** `codex/cloud-deployment-scaffolding`
**Scope:** Cloud setup is in progress. The Supabase schema and dashboard read access are live, Prefect workspace and managed work pool have been created, and deployment credentials are stored in GitHub and Prefect. Main-branch deployment succeeded, including the package install pull step, but new scheduled runs still fail to import `pm25_forecast`. A source-path bootstrap fix is prepared for Prefect's script-based flow loader. Streamlit hosting is blocked because the signed-in Streamlit account does not have GitHub admin access to this repository.

## 1. Project overview

This repository contains an experimental hourly PM2.5 forecasting demonstration for Mumbai, Thane, and Panvel. The baseline is a Scikit-learn `LinearRegression` model using target-time calendar features, location ID, and forecast horizon (1–24 hours). The project contract is an hourly forecast for each of the next 24 hours, generated once daily. Its purpose is to demonstrate a reproducible ML workflow. It is not a validated air-quality forecasting service.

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
    INF -.->|Optional flow write; remote service credentials pending| SB
    PF -.->|Invokes training code| TR
    PF -.->|Invokes prediction code| INF
    PF -.->|Two-minute preprocessing, EDA and logs| UI
    SB -.->|No deployed read path exists| UI
```

The implemented training command fetches the Air Quality API directly and saves a local CSV snapshot. It does not ingest observations into Supabase or read the training data from Supabase. The Prefect module wraps training, prediction, and preprocessing/EDA flows; `prefect.yaml` defines a two-minute DataOps deployment and a daily forecast deployment. The base Supabase migration, dashboard read-access migration, and API schema exposure are configured. The model is registered, and one forecast run is stored. A Prefect Cloud workspace and Serverless work pool (`pm25-managed`) have been created; no cloud deployment run or hosted Streamlit app has yet been verified.

Deployment scaffolding includes a Prefect DataOps deployment scheduled every two minutes, a daily prediction deployment, a GitHub Actions Ruff/deploy workflow, a Streamlit dashboard with Prefect API details, and a Supabase read-only migration for the dashboard. The base schema, read access, and one forecast run are present in Supabase. The Prefect workspace and `pm25-managed` Serverless pool are ready. Cloud secrets, deployment registration, scheduled run verification, Streamlit hosting, and successful cloud runs remain to be completed.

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
- The Supabase base migration and dashboard read-access migration are applied to the active project; three location rows, model registration, 72 forecast rows, RLS, and exposed `pm25` Data API schema were verified.
- Prefect workspace `PM2.5 Air Quality Prediction/default` and Serverless pool `pm25-managed` exist. Deployments and schedules were registered; initial runs crashed because `pm25_forecast` was not installed in the Serverless runtime. The deployment now installs the project and pinned dependencies, but Prefect's script-based loader still cannot resolve the package; the flow entrypoint now adds `src/` to `sys.path`. A successful follow-up run remains to be verified.

### Not implemented or awaiting deployment

- Streamlit dashboard source (`app.py`) is implemented; Streamlit hosting and remote data access are unverified.
- Production ingestion/backfill flows that persist Open-Meteo data to Supabase.
- Supabase-backed training-data retrieval.
- Prefect deployment definitions and GitHub Actions deployment workflow are prepared. The definitions target the existing `pm25-managed` Serverless pool. GitHub Actions deployment ran successfully after PR #3 merged, including the project install pull step, but scheduled runs continued crashing at flow import. The source-path bootstrap fix is now pending PR review and redeployment.
- The dashboard read-access migration is applied and the `pm25` schema is exposed through the Data API with RLS and read-only policies.
- Automated remote prediction persistence is not enabled; one seed forecast run was inserted and verified.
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
| `src/pm25_forecast/flows.py` | Callable Prefect training, prediction, and DataOps flows. |
| `src/pm25_forecast/dataops.py` | Dataset validation, preprocessing profile, correlations, binning, location encoding, and coefficient importance. |
| `prefect.yaml` | Two-minute DataOps and daily next-24-hour prediction deployments. |
| `.github/workflows/` | Ruff CI and Prefect deployment workflow. |
| `app.py` | Streamlit forecast dashboard and Prefect API activity/EDA dashboard. |
| `scripts/prefect_api_smoke.py` | Prefect API smoke check with HTTP statuses and sample records. |
| `docs/ASSIGNMENT_API_VALIDATION.md` | API validation instructions and required screenshot evidence. |
| `src/pm25_forecast/settings.py` | Root-relative `.env` loading and Pydantic settings. |
| `data/feature_discovery/` | Live feature availability JSON, request log, and location/API diagnostics. |
| `data/training/pm25_hourly.csv` | Reproducible 90-day Open-Meteo PM2.5 training snapshot; contains public-source estimates. |
| `data/predictions/` | Local generated prediction output; excluded by `.gitignore`. |
| `artifacts/models/pm25_linear/` | Versioned Joblib models and metadata. `v002` is the reported final split. |
| `docs/FEATURE_AVAILABILITY.md` | Feature discovery matrix, evidence, caveats, and candidate decisions. |
| `docs/MODEL_EVALUATION.md` | Held-out metrics overall, by location, and by horizon. |
| `supabase/migrations/` | Version-controlled SQL for locations, model registry, and predictions. |
| `supabase/migrations/202612090001_pm25_dashboard_read_access.sql` | Read-only public API access for the forecast dashboard. |
| `tests/` | Feature discovery, model pipeline, and mocked Supabase tests. |
| `pyproject.toml`, `uv.lock` | Project metadata, direct dependencies, and locked dependency graph. |
| `.env.example`, `.gitignore` | Safe configuration template and local/secret/generated-file exclusions. |

### Changeset review notes

Deployment scaffolding described here is present in the local working tree and has not been staged, committed, or pushed. The local `.env` is ignored by `.gitignore`; `.env.example` contains names/placeholders only and is not ignored. Keep generated predictions, credentials, caches, and local environment files out of Git.

The CSV is a roughly 1 MB public-source training snapshot intentionally referenced by the model metadata and README for reproducibility. The receiving team should confirm that repository policy permits checking in this generated dataset; it is not a ground-monitor dataset. The model files are small and intentionally versioned. `pm25_linear_v002` is the recommended artifact. `v001` is an earlier iteration whose metadata reports a 24-hour purge boundary that does not match its recorded train issue end; do not deploy or use v001 for acceptance.

Ignored local files include `.env`, `.venv/`, Python bytecode/cache directories, pytest/Ruff caches, logs, local database files, and `data/predictions/`. Do not add `.env`, credentials, runtime caches, or local prediction output to a commit.

## 4. Environment configuration

`.env.example` is the safe template. Copy it to `.env` for local work. The ignored `.env` currently contains blank integration credentials. **Never put actual values in this document, Git, logs, Streamlit client code, or a public issue.** For deployment, use the platform secret manager.

| Variable | Purpose / status |
|---|---|
| `SUPABASE_URL` | Supabase project URL. Required by the current Supabase SDK client. |
| `SUPABASE_SERVICE_ROLE_KEY` | Server-side key for model registration and prediction upsert. Keep private; never expose to a browser. |
| `SUPABASE_ANON_KEY` | Read-only key used by Streamlit to query forecast rows after the public-read migration is approved and applied. |
| `SUPABASE_DB_URL` | Placeholder for direct PostgreSQL tooling; current implementation uses the Supabase SDK and does not consume it. |
| `PREFECT_API_URL` | Prefect API endpoint; set to the workspace API URL for Prefect Cloud, or the local server URL for a local worker. |
| `PREFECT_API_KEY` | Prefect Cloud authentication key. Usually unnecessary for a local server. |
| `APP_ENV` | Environment label; defaults to `local`. |
| `APP_TIMEZONE` | Display/business timezone; defaults to `Asia/Kolkata`. |
| `LOG_LEVEL` | Intended logging level; current flow code does not configure a project-wide logging system from it. |
| `STREAMLIT_SERVER_PORT` | Optional local Streamlit server setting. |
| `STREAMLIT_SERVER_HEADLESS` | Optional local Streamlit server setting. |

Current Pydantic settings load `.env` from the repository root. Prefect and Streamlit also recognize their standard environment settings when those packages/apps are run. The dashboard requires `SUPABASE_URL`, `SUPABASE_ANON_KEY`, `PREFECT_API_URL`, and a read-scoped `PREFECT_API_KEY`; prediction flows require `SUPABASE_URL` and `SUPABASE_SERVICE_ROLE_KEY`.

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

Run the scheduled-flow body locally and check Prefect API authentication/results:

```powershell
uv run python -c "from pm25_forecast.flows import dataops_monitoring_flow; dataops_monitoring_flow()"
uv run python scripts/prefect_api_smoke.py
```

Start the Streamlit dashboard locally after setting `SUPABASE_URL` and `SUPABASE_ANON_KEY` in `.env` and applying the dashboard read-access migration:

```powershell
uv run streamlit run app.py
```

`prefect.yaml` defines the two-minute DataOps deployment and daily next-24-hour forecast deployment on the `pm25-managed` Prefect Serverless pool. No worker host is needed.

## 6. Deployment responsibilities and prerequisites

The receiving team should complete and verify these steps in the target accounts; none are presumed complete.

### Prefect

- Prefect Cloud workspace `PM2.5 Air Quality Prediction/default` and Serverless work pool `pm25-managed` have been created. The pool has the required runtime packages, small compute profile, and Supabase runtime environment; no worker host is needed. Flow runs pull the public GitHub `main` branch into their working directory.
- GitHub repository Actions secrets `PREFECT_API_URL` and `PREFECT_API_KEY` are configured for the deployment workflow. The Prefect API key currently expires on 2027-01-09 and must be rotated before then.
- `prefect.yaml` schedules DataOps every two minutes and prediction daily at 06:00 Asia/Kolkata. The forecast uses `pm25_linear_v002` and still emits hourly horizons 1–24. The DataOps run reports missingness, types, numeric and location correlations, PM2.5 bins, location encoding counts, and coefficient-importance summaries to Prefect logs.
- Register a successful flow run and verify that `prefect_flow_run_id` is saved with forecast rows.

### Supabase

- The base migration `supabase/migrations/202612070001_pm25_model_predictions.sql` is applied to the single active project; the three location seed rows were verified.
- Verify the table/index constraints and migration idempotency in a non-production environment.
- The `pm25` schema is exposed in Supabase Data API settings. RLS and read-only anon/authenticated policies are enabled for dashboard reads; no browser/public write access is granted.
- `SUPABASE_URL` and the Supabase server-side secret key are configured in the Prefect managed-pool runtime. Do not put this key in Streamlit client/browser configuration.
- The checked-in v002 artifact has been checksum-validated and registered in the project; one local prediction run is stored and verified with 72 rows.
- The flow loads the checked-in artifact from the repository clone, not from the registry's `artifact_uri`. Keep the deployment parameter and artifact path aligned; move artifacts to shared storage if they stop being versioned in Git.

### Streamlit

- Deploy `app.py` from the repository root to Streamlit Community Cloud. Add `SUPABASE_URL`, `SUPABASE_ANON_KEY`, `PREFECT_API_URL`, and a read-scoped `PREFECT_API_KEY` as Streamlit secrets; never provide the service-role key or Prefect deployment key to the dashboard.
- The public dashboard read policies and `pm25` schema exposure are configured. The hosted app still needs to be created and its read-only Supabase and Prefect API settings added.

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
- **Supabase integration:** RLS, schema exposure, seed rows, model registration, and 72 forecast rows were verified in the connected project. Automated tests still use a fake client; repeat-run idempotency and production-like failure behavior need acceptance checks.
- **Supabase security:** RLS is enabled on the three exposed `pm25` tables with read-only anon/authenticated policies. Keep `SUPABASE_SERVICE_ROLE_KEY` only in the Prefect server-side runtime.
- **Prefect integration:** Cloud authentication and deployment registration are verified. The latest source install step completed, but the script-based flow loader still could not import the package; merge and deploy the new `src/` path bootstrap, then verify flow execution, Supabase persistence, and run logging.
- **Streamlit:** The app and public read migration are implemented; hosted app configuration and live dashboard reads remain unverified.
- **Artifact version:** `v001` is an earlier run and has inconsistent purge-boundary metadata. `v002` is the reported artifact; the receiving team should retain or exclude v001 deliberately and avoid selecting it as active.
- **Generated training data:** Confirm repository/data-retention policy permits committing the 90-day public-source CSV. It supports reproducibility, but a deployment may instead fetch from the source or a governed data store.

## 9. Handoff acceptance checklist

- [ ] Confirm the reviewed working-tree files intended for handoff are staged by the repository owner; exclude `.env`, credentials, caches, and local prediction output.
- [ ] Decide whether to retain the historical `v001` artifact and the generated training CSV in Git.
- [ ] Confirm the `v002` artifact checksum against its metadata and make it available to the chosen worker.
- [x] Configure Prefect and Supabase runtime secrets; verify no secret entered Git history or logs.
- [x] Apply the SQL migrations and verify schema exposure, read-only grants, seed locations, model registration, and forecast rows.
- [ ] Run model registration and confirm the expected active model version and checksum.
- [ ] Run one prediction flow and verify 72 hourly forecasts (3 locations × 24 horizons), issue/target timestamps, version, flow-run ID, and status.
- [ ] Verify the DataOps deployment runs every two minutes, logs preprocessing/EDA details, and the dashboard displays at least four Prefect API-derived details.
- [ ] Run `scripts/prefect_api_smoke.py`, record successful HTTP statuses, and capture the dashboard/API screenshots required by the assignment.
- [ ] Verify repeat-run upserts preserve forecast vintages and do not overwrite a different prediction run.
- [ ] Save Prefect and Supabase runtime secrets, register deployments, and verify scheduled runs and observability. No worker is needed for the Serverless pool.
- [ ] Deploy Streamlit and verify read-only access and that no service-role key reaches the client.
- [ ] Review the model's underperformance and source limitations; approve or reject any operational use explicitly.
- [ ] Record external integration tests and deployment evidence without including secrets.
