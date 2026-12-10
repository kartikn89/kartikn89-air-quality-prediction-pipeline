# PM2.5 forecasting pipeline

An experimental end-to-end data engineering and ML demonstration for Mumbai, Thane and Panvel. The v1 model is a simple Scikit-learn linear regression using only deterministic target-time calendar features, location and forecast horizon. It is not a validated air-quality forecasting service. Historical air-quality inputs/labels are Open-Meteo CAMS grid estimates, not regulatory ground-monitor measurements.

## Environment setup (Windows PowerShell)

Install `uv`, then from this repository root:

```powershell
uv venv
uv sync
Copy-Item .env.example .env
```

The checked-in `uv.lock` pins the full dependency graph. Supabase variables in `.env` are placeholders; never commit `.env`.

## Training data, model and predictions

The discovery assessment included per-variable coverage diagnostics, not PM2.5 hourly values. Fetch and save the assessed historical period first:

```powershell
uv run python -m pm25_forecast.training_data --start-date 2026-09-07 --end-date 2026-12-05
uv run python -m pm25_forecast.train
```

Training writes a source-faithful snapshot to `data/training/pm25_hourly.csv`, a versioned Joblib artifact and metadata under `artifacts/models/pm25_linear/pm25_linear_vNNN/`, and `docs/MODEL_EVALUATION.md`. The snapshot and intentionally versioned model artifact are retained in Git for this demonstration. Model outputs are historical API estimates, not ground truth.

Generate and locally save 72 predictions (24 horizons × 3 locations):

```powershell
$latest = Get-ChildItem artifacts\models\pm25_linear -Directory | Sort-Object Name -Descending | Select-Object -First 1
uv run python -m pm25_forecast.predict --artifact-dir $latest.FullName --skip-supabase
```

For Supabase persistence, first apply `supabase/migrations/202612070001_pm25_model_predictions.sql`, configure `.env`, and expose the `pm25` schema in Supabase's API settings. Re-run training after configuring credentials so the new artifact version is registered in `pm25.model_registry`, then use that version's artifact directory and omit `--skip-supabase`:

```powershell
uv run python -m pm25_forecast.train
$latest = Get-ChildItem artifacts\models\pm25_linear -Directory | Sort-Object Name -Descending | Select-Object -First 1
uv run python -m pm25_forecast.predict --artifact-dir $latest.FullName
```

The prediction writer preserves each run as a vintage, includes issue/target timestamps, horizon, model version and feature snapshot, and uses the Supabase `service_role` key only in this server-side process. Without Supabase credentials and the migration, local predictions still work but remote persistence cannot complete.

## Dashboard and cloud deployment

The project contract is hourly PM2.5 predictions for the next 24 hours (horizons 1–24) for Mumbai, Thane and Panvel. `app.py` is a Streamlit dashboard that reads the latest prediction run from Supabase using the read-only `SUPABASE_ANON_KEY`. Run it locally with `uv run streamlit run app.py` after configuring `SUPABASE_URL` and `SUPABASE_ANON_KEY` in `.env`.

`prefect.yaml` defines two deployments: a DataOps preprocessing/EDA run every two minutes and a daily next-24-hour prediction at 06:00 Asia/Kolkata. The forecast cadence does not change its hourly horizons 1–24. The DataOps flow validates the checked-in snapshot, computes summary/correlation/binning/encoding and coefficient-importance diagnostics, and publishes its run report in Prefect logs.

The Supabase base schema and read-only dashboard access are configured in the connected project, and `pm25_linear_v002` is registered. The `pm25` schema is exposed through the Data API with RLS and SELECT-only access for dashboard reads. Prefect Cloud workspace `PM2.5 Air Quality Prediction/default` and its `pm25-managed` Serverless work pool are configured with Supabase credentials. The deploy workflow's Prefect API secrets are saved in GitHub. The latest deployment installed the checked-out package and pinned runtime dependencies, but Prefect still failed to import `pm25_forecast` when loading the flow script. A source-path bootstrap fix is pending deployment and successful scheduled-run verification. Streamlit hosting is blocked until the GitHub repository owner grants Streamlit Community Cloud admin access.

For Streamlit Community Cloud, deploy `app.py` from the repository root and add `SUPABASE_URL`, `SUPABASE_ANON_KEY`, `PREFECT_API_URL`, and a read-scoped `PREFECT_API_KEY` as app secrets. The dashboard displays forecast rows plus Prefect API flow, deployment, run, schedule, EDA, and log details. See `docs/ASSIGNMENT_API_VALIDATION.md` for API check instructions and required screenshots. The dashboard is for demonstration: the documented model underperforms the persistence baseline and must not be treated as a validated air-quality service. See `docs/DEPLOYMENT_HANDOFF.md` for setup and acceptance details.

Prefect entry points are `pm25_forecast.flows.model_training_flow` and `pm25_forecast.flows.pm25_prediction_flow`. Trigger them locally with:

```powershell
uv run python -c "from pm25_forecast.flows import model_training_flow; model_training_flow()"
$latest = Get-ChildItem artifacts\models\pm25_linear -Directory | Sort-Object Name -Descending | Select-Object -First 1
uv run python -c "from pm25_forecast.flows import pm25_prediction_flow; pm25_prediction_flow(r'$($latest.FullName)')"
```

The repository contains local callable Prefect flows and Serverless deployment definitions. Streamlit is a direct dependency for the dashboard. PyArrow is not needed for the CSV source snapshot.

## Tests and lint

```powershell
uv run pytest
uv run ruff check src tests
```

The training split is chronological by issue time. Training examples whose target windows reach the test period are purged. No target-time observed PM2.5, AQI, or weather value enters the feature matrix. The evaluation report includes MAE, RMSE and R² overall, by location and by horizon, plus a persistence baseline. Historical PM2.5 context freshness and real-time source semantics remain uncertain; therefore this is a reproducible educational pipeline, not a service-quality forecast.
