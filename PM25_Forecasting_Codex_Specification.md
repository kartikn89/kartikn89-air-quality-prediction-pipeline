# PM2.5 Next-Day Forecasting Platform
## Codex Implementation Specification

**Status:** Implementation-ready project brief  
**Primary objective:** Build an end-to-end hourly PM2.5 forecasting platform for Mumbai, Thane and Panvel using Open-Meteo, Prefect, Supabase, scikit-learn and Streamlit.  
**Execution environment:** Local Windows desktop, GitHub repository already initialized in the target directory.  
**Timezone:** `Asia/Kolkata` for presentation and business scheduling; store timestamps in UTC (`timestamptz`) and preserve source timezone metadata.

---

# 0. Instructions to Codex

You are implementing a complete, production-minded educational data engineering and ML project in the already initialized Git repository.

Before changing files:

1. Inspect the repository, current branch, remotes, existing files and Git status.
2. Preserve existing user work. Never overwrite or delete unrelated files.
3. Read this specification fully and turn it into an implementation checklist.
4. Inspect the current Open-Meteo API documentation and validate actual response schemas before hardcoding assumptions.
5. Implement in small, testable phases. Run tests after each phase.
6. Do not invent credentials, API responses, successful runs, model metrics or screenshots.
7. Do not commit `.env`, credentials, service-role keys, local database dumps, virtual environments or generated secrets.
8. Do not make destructive Git operations (`reset --hard`, force push, branch deletion, history rewrite).
9. Commit and push completed work to the already configured GitHub remote only after tests pass and the working tree has been reviewed for secrets and unintended files. Do not force-push.
10. If a required external credential or account setup is missing, create the exact setup instructions and `.env.example`, then stop only the blocked integration while continuing work that can be completed locally.
11. Maintain `README.md`, `docs/`, tests and screenshots as implementation evolves.
12. Never report an acceptance criterion as complete unless it has been implemented and verified.

## Required operating behaviour

- First inspect the repository and report its current state.
- Create a phased implementation plan in `docs/IMPLEMENTATION_PLAN.md`.
- Implement the project; do not merely generate boilerplate.
- Keep functions modular, typed where practical, documented and testable.
- Use configuration files for locations, schedules, API variables and model settings.
- Add retries, timeouts, rate-limit handling, structured logging and idempotent database writes.
- Make local development possible without Docker.
- Keep the code compatible with a local Prefect Process worker.
- Use environment variables for secrets and runtime configuration.
- Ensure every persisted operational table has `__loaded_at` (double underscore, exactly as specified) and relevant source/run metadata.
- Keep UTC timestamps in storage. Convert to `Asia/Kolkata` only for display and user-facing schedule configuration.
- Add an explicit data-source disclaimer: Open-Meteo air-quality outputs are modelled grid estimates/forecasts, not regulatory ground-monitor measurements.

---

# 1. Project objective and scope

Build an end-to-end system that:

1. Ingests the latest three months of hourly air-quality and meteorological data for three locations.
2. Stores raw/standardized observations and operational metadata in Supabase PostgreSQL.
3. Orchestrates ingestion, validation, transformation, prediction and logging with Prefect.
4. Trains a linear regression baseline locally.
5. Versions and registers trained model artifacts.
6. Runs next-24-hour hourly PM2.5 predictions every six hours.
7. Stores predictions with forecast issue time, target timestamp, location and model version.
8. Presents predictions on a map and in historical tables using Streamlit.
9. Provides an EDA page for descriptive statistics, correlations, feature relationships, encoding, binning, feature importance and charts.
10. Provides a pipeline monitoring page backed by Supabase run and task logs.
11. Captures genuine screenshots of the implemented application and project evidence in the Git repository.

## Out of scope for the first release

- Production-grade regulatory air-quality alerts.
- Mobile application.
- Deep learning or neural networks.
- Multi-year seasonal forecasting.
- Guaranteed 24/7 hosted orchestration.
- Docker/Kubernetes deployment.
- Automated retraining on every six-hour prediction run.

The initial system is a locally operated, demonstrable forecasting platform. Its limitations must be explicit.

---

# 2. Locations

Create a central configuration file, for example `config/locations.yaml`.

| location_id | location_name | latitude | longitude |
|---|---|---:|---:|
| mumbai | Mumbai | 19.0728 | 72.8826 |
| thane | Thane | 19.2183 | 72.9781 |
| panvel | Panvel | 18.9888 | 73.1101 |

Use these exact coordinates. Do not geocode or silently replace them.

All three locations must be configurable without changing application code.

---

# 3. Data sources and API contracts

Use the following official documentation as the source of truth:

1. Air Quality API: https://open-meteo.com/en/docs/air-quality-api
2. Historical Forecast API: https://open-meteo.com/en/docs/historical-forecast-api
3. Historical Weather API, for fallback/context only: https://open-meteo.com/en/docs/historical-weather-api
4. Prefect schedules: https://docs.prefect.io/v3/concepts/schedules
5. Prefect deployments from Python: https://docs.prefect.io/v3/how-to-guides/deployments/deploy-via-python
6. Supabase PostgreSQL: https://supabase.com/docs/guides/database
7. Streamlit multipage apps: https://docs.streamlit.io/get-started/tutorials/create-a-multipage-app

## 3.1 Air-quality source

Endpoint:

`https://air-quality-api.open-meteo.com/v1/air-quality`

Historical ingestion window:

- Backfill exactly 90 completed calendar days at hourly resolution.
- Prefer an explicit inclusive `start_date` and `end_date`, calculated at runtime in `Asia/Kolkata` (for example, if run on 2026-12-06, use 2026-09-07 through 2026-12-05).
- If using `past_days`, explicitly set `forecast_days=0` for historical backfill. The Air Quality API defaults `forecast_days` to 5; omitting it while requesting `past_days=92` can return 92 past days plus 5 forecast days (97 days total).
- Do not mix future forecast rows into the historical training/backfill dataset. Keep historical backfill and future forecast ingestion as separate request modes and record the request mode.
- Use `timezone=UTC` for stable storage and joins. If requesting local-time dates, normalize returned timestamps carefully to UTC and retain the source timezone.
- Request multiple locations in separate requests initially, unless a multi-coordinate response has been explicitly tested and handled.

**Validated API behaviour:** The live test using `past_days=92` returned 2,328 hourly rows from 2026-09-05 00:00 through 2026-12-10 23:00 in `Asia/Kolkata`. This is 97 calendar days and is explained by the API's default of five forecast days in addition to the requested past window. Codex must not interpret all 97 days as historical observations.

Target variable:

- `pm2_5`

Primary pollutant features:

- `carbon_dioxide`
- `carbon_monoxide`
- `nitrogen_dioxide`
- `sulphur_dioxide`

Additional air-quality variables to ingest if available:

- `pm10`
- `ozone`
- `ammonia`
- `dust`
- `aerosol_optical_depth`
- `methane`
- `nitrogen_monoxide`
- `european_aqi`
- `us_aqi`
- `uv_index`
- `uv_index_clear_sky`

Do not assume every variable is available, supported for every domain, populated for every timestamp, or at the same temporal resolution. Inspect `hourly_units`, response metadata, returned arrays and null rates. Store units and source metadata.

**CO2 validation:** The live test confirmed that `carbon_dioxide` is returned and its unit is `ppm`. Open-Meteo's Air Quality API documentation defines CO2 as an instantaneous hourly variable close to the surface. In the Mumbai test sample (2,328 rows), CO2 had 16 missing values (0.687%), 97 unique values overall, 10–18 unique values per sampled day, and 11.13% unchanged consecutive hourly values. Treat CO2 as a valid candidate feature, not as an automatically approved model feature. Validate the same coverage and behaviour separately for Mumbai, Thane and Panvel. Do not infer physical accuracy or independent sensor measurement from the presence of non-null values.

For every requested variable, capture `hourly_units` from the response. Do not hardcode units based solely on memory or infer units from the variable name. The observed units in the Mumbai test were:
- `pm10`, `pm2_5`, `carbon_monoxide`, `nitrogen_dioxide`, `sulphur_dioxide`: `μg/m³`
- `carbon_dioxide`: `ppm`

Never fabricate or interpolate a missing pollutant series merely to satisfy the feature list. Preserve missing values and handle them through a documented, train-fitted preprocessing strategy or exclude the feature based on coverage thresholds.

Open-Meteo air-quality outputs are modelled CAMS grid data, not direct ground-station readings. Store `data_source='open_meteo_cams'` and display the disclaimer in the app.

## 3.2 Meteorological source

Use the Historical Forecast API for archived forecast weather values wherever feasible:

`https://historical-forecast-api.open-meteo.com/v1/forecast`

Hourly variables:

Required:
- `temperature_2m`
- `relative_humidity_2m`
- `surface_pressure` or `pressure_msl` (choose one consistently; prefer `surface_pressure` and document it)
- `wind_speed_10m`

Recommended additional features:
- `wind_direction_10m`
- `wind_gusts_10m`
- `precipitation`
- `rain`
- `cloud_cover`
- `shortwave_radiation`
- `boundary_layer_height` if supported by the selected API/model and location

If a variable is not available in the selected Historical Forecast API for the requested dates, verify the official API variable list. Use Historical Weather API as a documented fallback for descriptive EDA only. Do not silently mix actual/reanalysis weather with forecast weather in model training without a `weather_data_source` field and a clear model design decision.

The Historical Forecast API is preferred for training features because it better matches the forecast values available at prediction time. It is not identical to observed station weather, and its model versions can change over time.

## 3.3 Forecast-time source

At inference time, fetch the next 24 hours of weather forecast inputs for each location from the Open-Meteo Forecast API:

`https://api.open-meteo.com/v1/forecast`

The Air Quality API can return forecast pollutant variables, but a feature is eligible only if equivalent forecast-time values are available in the historical training design. Do not train on historical/reanalysis pollutant values at target timestamps and then infer using future pollutant forecasts without documenting and evaluating that source/forecast-vintage mismatch.

For the first model version, use pollutant observations available at or before the forecast issue time as lagged/context features. Use archived weather forecasts from the Historical Forecast API for target-hour weather covariates. Do not use future observed pollutant values. Do not use future `pm2_5` or AQI values as predictors because they are target-derived or directly encode the target.

If archived forecast vintages for future pollutant covariates are not available for training, exclude future pollutant forecasts from the first model feature set. They may be evaluated in a separate experiment only when a defensible historical forecast-vintage training dataset is available. Keep training and inference feature contracts identical.

## 3.4 API validation

Build a reusable client with:

- HTTP timeout.
- Bounded retries with exponential backoff for transient failures.
- HTTP status validation.
- JSON schema/shape validation.
- Response metadata capture.
- Unit capture.
- Null-rate reporting.
- Duplicate timestamp checks.
- Array-length consistency checks.
- Request parameters logged without secrets.
- Clear handling of HTTP 429 and 5xx.
- No retry loop for permanent 4xx errors unless explicitly appropriate.

Add tests using mocked responses. Add an optional live smoke test that requires no API key for the public endpoints, subject to provider terms and rate limits.

---

# 4. Critical modelling design

## 4.1 Define the forecast target precisely

The user requests next-day PM2.5 prediction. Implement a rolling 24-hour hourly forecast:

- Each forecast run has an `issued_at` timestamp.
- For each location, predict PM2.5 for each of the next 24 hourly target timestamps.
- Each prediction row represents one location and one target timestamp.
- Store both `issued_at` and `target_timestamp`.
- The UI must distinguish forecast issue time from the time being predicted.

Do not collapse the next 24 hours into one daily average. A daily summary can be derived for display, but hourly predictions remain the canonical output.

## 4.2 Avoid target leakage

For a prediction issued at time `t` and target horizon `h` (1–24 hours), every feature must be either:
1. known at or before issue time `t`, or
2. a forecast covariate that was available at issue time `t` for target timestamp `t+h`.

Never use:
- Actual future temperature.
- Actual future humidity.
- Actual future pressure.
- Actual future wind.
- Actual future pollutant measurements.
- Future `pm2_5`, AQI or any target-derived statistic.
- Any rolling/aggregate statistic calculated using observations after issue time.

Use archived forecast weather for historical training feature reconstruction wherever possible. At prediction time, use current forecast API values. Record the source, model/run metadata and forecast issue/vintage timestamp where available.

For pollutant predictors in the first release, use lagged/context values known at issue time, such as the latest available concentration and explicitly shifted lag/rolling features. Do not join historical pollutant values at the future target timestamp into the feature row.

If the historical air-quality series is modelled/reanalysis data rather than archived forecast vintages, disclose the train/inference distribution mismatch. Do not claim that the model has been backtested under perfectly identical real-time conditions.

## 4.3 Features

Start with these features, subject to source availability:

**Air quality**
- carbon_dioxide
- carbon_monoxide
- nitrogen_dioxide
- sulphur_dioxide
- pm10
- ozone
- ammonia
- dust
- aerosol_optical_depth

**Weather**
- temperature_2m
- relative_humidity_2m
- surface_pressure
- wind_speed_10m
- wind_direction_10m
- wind_gusts_10m
- precipitation
- rain
- cloud_cover
- shortwave_radiation
- boundary_layer_height (optional if supported)

**Engineered time features**
- hour of day
- day of week
- day of year
- month
- weekend flag
- cyclic hour encoding (`sin`/`cos`)
- cyclic day-of-year encoding (`sin`/`cos`)

**Lag/rolling features**
- PM2.5 lags (1, 3, 6, 12, 24 hours), calculated using only values available at issue time
- pollutant lags where available and causally valid, including CO2 only when its per-location coverage and temporal behaviour pass validation
- rolling PM2.5 mean/std over 3, 6, 12 and 24 hours, calculated strictly from observations at or before issue time
- rolling pollutant summaries calculated strictly from observations at or before issue time
- rolling weather summaries only when their source values are available at issue time

**Feature-availability rule:** A variable may be included in EDA even when it is excluded from the model. Maintain a feature-availability matrix with at least: feature name, unit, historical training source, inference-time source, availability at issue time, missing percentage by location, temporal-resolution diagnostics, leakage risk, and inclusion decision/reason.

The first model should use:
- target-hour archived weather forecast covariates reconstructed from the Historical Forecast API;
- pollutant and PM2.5 lag/context features known at issue time;
- calendar/time features;
- location and forecast horizon.

Do not include future pollutant forecast values in the first model unless historical forecast vintages for those exact pollutant variables can be reconstructed for training. Do not include future `pm2_5` or AQI as a feature.

The training pipeline and inference pipeline must share one feature-engineering implementation and one persisted feature schema. Add tests proving feature columns, order, units and missing-value handling are identical.

A 24-hour horizon means lag features at the forecast target time must be constructed only from values known at issue time or from an explicitly defined forecast feature. Do not use future target PM2.5 lags that are unknown at issue time. If autoregressive recursive prediction is implemented, make it explicit and test the recursive sequence. For the first version, prefer a direct horizon-aware model using issue-time features plus forecast covariates and calendar features.

## 4.4 Model baseline

Use scikit-learn `Pipeline` with:
- `ColumnTransformer`
- numeric imputation
- categorical imputation/encoding only if categorical features are used
- `StandardScaler` where appropriate
- `LinearRegression` as the baseline estimator

Categorical variables:
- Treat `location_id` as categorical, not as a numeric magnitude.
- Use OneHotEncoder with `handle_unknown='ignore'`.
- Do not ordinal-encode city names.

Add a persistence baseline:
- Last known PM2.5 value, carried forward for each forecast horizon, or a clearly defined seasonal/hourly naive baseline.
- Compare regression performance with this baseline.

Do not add a Random Forest or XGBoost to the required first version. They may be an optional comparison only after the linear regression pipeline is complete.

## 4.5 Training and evaluation

- Train locally from the historical dataset in Supabase or a reproducible local export.
- Use chronological train/validation/test splits, not random shuffling.
- Construct supervised examples by forecast issue time and horizon: one issue time `t` produces target rows for `t+1` through `t+24`; features must obey the issue-time availability rule.
- Include `forecast_horizon_hours` (1–24) as a model feature or train separate horizon models, and document the choice.
- Keep all examples associated with the same issue-time window in the same split. Avoid splitting overlapping forecast windows across train and test in a way that leaks nearly identical contexts.
- Use a walk-forward or expanding-window validation if practical.
- Keep the final test period untouched until model selection is complete.
- Evaluate overall and separately by location.
- Evaluate by forecast horizon (1 to 24 hours).
- Report MAE, RMSE and R².
- Report baseline metrics.
- Plot actual vs predicted, residuals, error by horizon and error by location.
- Save training period, validation period, test period, feature list, target definition, metrics, source coverage and data-quality summary with model metadata.
- If the dataset is too small or incomplete after feature validation, fail training with a clear reason rather than quietly training on a tiny or biased sample.

## 4.6 Model versioning

Use semantic/simple incrementing versions such as:
- `pm25_linear_v001`
- `pm25_linear_v002`

Save model artifacts locally under:

`artifacts/models/<model_name>/<version>/model.joblib`

Save a companion `metadata.json` containing:
- model name and version
- created timestamp
- estimator and preprocessing description
- feature names and order
- target definition
- training date range
- validation/test date ranges
- metrics
- source/API metadata
- code Git commit SHA
- Python and key package versions
- artifact checksum (SHA-256)

Add `artifacts/` to `.gitignore` by default unless a deliberate small demo artifact is explicitly selected for version control. Store the model artifact in Supabase Storage or a configured durable artifact location if a remote worker is later introduced. Store model metadata in the Supabase database now.

Do not claim that a model is reproducible unless the training data snapshot, feature code version and package versions are recorded.

---

# 5. Prefect orchestration

Use Prefect 3 APIs and verify exact syntax against the installed version. Pin a tested version in dependency files.

## 5.1 Flows

Implement separate flows or clearly separated subflows:

1. `historical_backfill_flow`
   - Initial 90-day hourly ingestion for all locations.
   - Can be manually triggered.
   - Idempotent upsert by location + source timestamp + source.
   - Must be restartable and safe to rerun.

2. `hourly_ingestion_flow`
   - Fetch recent overlapping air-quality and weather windows.
   - Upsert observations.
   - Validate completeness and record data-quality checks.
   - Overlap a few recent hours to capture delayed corrections.
   - Avoid creating duplicate rows.

3. `feature_build_flow`
   - Build training/forecast feature tables or views.
   - Enforce timestamp joins and feature parity.
   - Record rejected rows and null rates.

4. `model_training_flow`
   - Explicitly triggered locally or on a defined retraining schedule.
   - Train, evaluate and register a new model version.
   - Do not automatically retrain every six hours.

5. `pm25_prediction_flow`
   - Fetch next 24 hours of forecast covariates.
   - Load the selected registered model artifact.
   - Validate required features.
   - Generate 24 hourly predictions per location.
   - Persist predictions and run metadata.

6. `pipeline_housekeeping_flow` (optional)
   - Retention checks, stale-run checks and data-quality summaries.
   - Never delete useful data without an explicit retention policy.

## 5.2 Scheduling requirement

Required cadence:

- Bootstrap ingestion: every 5 minutes during the first 60 minutes after initial activation.
- Steady-state ingestion: hourly after bootstrap.
- Prediction flow: every 6 hours.

Implement bootstrap and steady-state as distinct Prefect deployments/schedules so the bootstrap schedule can be disabled after its 60-minute window. Use a reliable supervisor/activation mechanism or an explicit documented operator command that switches schedules at the deadline. The switch must be idempotent, observable and tested. Do not leave both ingestion schedules running indefinitely.

The 5-minute schedule is an orchestration cadence, not a requirement to download the full 90-day history every five minutes. The first backfill should run once; subsequent bootstrap runs should fetch only a small recent overlap/incremental window.

Prevent overlapping runs:
- Set appropriate concurrency limits or use a database advisory lock/lease per flow and location.
- Use unique idempotency keys.
- Record skipped/blocked runs clearly.
- Set sensible timeouts.

If Prefect scheduling APIs differ in the installed version, document the selected implementation and test it. Do not invent unsupported schedule parameters.

## 5.3 Local worker and model path

For the first release:
- Use a local Prefect Process work pool.
- Run the worker from the project virtual environment.
- Configure deployments to execute the repository code in the local project environment.
- Resolve artifact paths relative to a configured project root, not the shell's current working directory.
- Confirm the model file exists and checksum matches the registered metadata before inference.
- Fail clearly if the model artifact is missing or mismatched.

No Docker image is required for this local setup.

Document that a local worker requires the desktop to be powered on, connected and running. If code is later executed on another machine or a hosted worker, the local artifact path will not exist there; migrate artifacts to Supabase Storage or another shared artifact store and configure remote code storage.

## 5.4 Prefect logging

Use Prefect-native flow/task logging and also write application-level logs to Supabase.

Capture:
- Prefect flow run ID
- task run ID where available
- flow/deployment name
- task name
- start/end timestamps
- status
- duration
- location, if applicable
- records fetched/inserted/updated/rejected
- API endpoint/source (without secrets)
- error class and safe error message
- retry count
- model version where applicable

Logs must not contain service keys, passwords, tokens or full secret-bearing connection strings.

---

# 6. Supabase data architecture

Use one dedicated PostgreSQL schema:

`pm25`

Create version-controlled SQL migrations under `supabase/migrations/`.

Do not rely on manually creating tables in the dashboard without saving matching migrations.

## 6.1 Conventions

- Primary keys: UUID or identity as appropriate.
- All timestamps: `timestamptz`.
- Storage timestamps: UTC.
- All persisted operational tables include `__loaded_at timestamptz NOT NULL DEFAULT now()`.
- Use `source_timestamp` for the timestamp represented by the upstream data.
- Use `fetched_at` for when the API response was retrieved.
- Use `prefect_flow_run_id` to trace pipeline execution.
- Use unique constraints for idempotent ingestion.
- Index location/time and run/time access patterns.
- Store numeric measurements in appropriate numeric/double precision columns.
- Store raw API payloads as JSONB where useful for debugging, but avoid duplicating huge payloads on every row.
- Avoid broad public access to the schema.
- Never expose the Supabase service-role key to Streamlit browser/client code.

## 6.2 Required tables

### A. `pm25.locations`

Columns:
- `location_id text primary key`
- `location_name text not null`
- `latitude double precision not null`
- `longitude double precision not null`
- `is_active boolean not null default true`
- `created_at timestamptz not null default now()`
- `__loaded_at timestamptz not null default now()`

Seed the three configured locations.

### B. `pm25.air_quality_observations`

One row per location/source timestamp.

Columns:
- `id bigint generated always as identity primary key`
- `location_id text not null references pm25.locations(location_id)`
- `source_timestamp timestamptz not null`
- `pm2_5 double precision`
- `pm10 double precision`
- `carbon_dioxide double precision`
- `carbon_monoxide double precision`
- `nitrogen_dioxide double precision`
- `sulphur_dioxide double precision`
- `ozone double precision`
- `ammonia double precision`
- `dust double precision`
- `aerosol_optical_depth double precision`
- `methane double precision`
- `nitrogen_monoxide double precision`
- `european_aqi double precision`
- `us_aqi double precision`
- `source text not null`
- `source_domain text`
- `source_timezone text`
- `source_units jsonb`
- `fetched_at timestamptz not null`
- `prefect_flow_run_id text`
- `raw_metadata jsonb`
- `__loaded_at timestamptz not null default now()`

Unique constraint:
`(location_id, source_timestamp, source)`

Add indexes on `(location_id, source_timestamp desc)` and `source_timestamp`.

### C. `pm25.weather_observations`

One row per location/source timestamp.

Columns:
- `id bigint generated always as identity primary key`
- `location_id text not null references pm25.locations(location_id)`
- `source_timestamp timestamptz not null`
- `temperature_2m double precision`
- `relative_humidity_2m double precision`
- `surface_pressure double precision`
- `pressure_msl double precision`
- `wind_speed_10m double precision`
- `wind_direction_10m double precision`
- `wind_gusts_10m double precision`
- `precipitation double precision`
- `rain double precision`
- `cloud_cover double precision`
- `shortwave_radiation double precision`
- `boundary_layer_height double precision`
- `weather_data_source text not null`
- `source_model text`
- `source_timezone text`
- `source_units jsonb`
- `fetched_at timestamptz not null`
- `prefect_flow_run_id text`
- `raw_metadata jsonb`
- `__loaded_at timestamptz not null default now()`

Unique constraint:
`(location_id, source_timestamp, weather_data_source)`

### D. `pm25.data_quality_checks`

Columns:
- `id bigint generated always as identity primary key`
- `check_timestamp timestamptz not null`
- `location_id text`
- `dataset_name text not null`
- `check_name text not null`
- `status text not null`
- `severity text not null`
- `expected_value jsonb`
- `observed_value jsonb`
- `details text`
- `prefect_flow_run_id text`
- `__loaded_at timestamptz not null default now()`

Examples:
- API response success.
- Expected variable returned.
- CO2 null percentage below threshold.
- No duplicate timestamps.
- Hourly timestamp continuity.
- Feature completeness.
- Data freshness.
- Outlier/range checks.
- Row count threshold.

Do not silently delete outliers. Flag them and retain source data.

### E. `pm25.model_features`

A reproducible feature snapshot/view for model training and analysis.

For a persisted table, include:
- `id bigint generated always as identity primary key`
- `location_id text not null`
- `issue_timestamp timestamptz not null`
- `target_timestamp timestamptz not null`
- `forecast_horizon_hours integer not null`
- `target_pm2_5 double precision`
- engineered feature columns, all calculated from data available at `issue_timestamp` or valid forecast covariates available at that issue time
- `feature_set_version text not null`
- `feature_availability_metadata jsonb`
- `source_max_timestamp timestamptz`
- `prefect_flow_run_id text`
- `__loaded_at timestamptz not null default now()`

Unique constraint should include `(location_id, issue_timestamp, target_timestamp, feature_set_version)`. This table represents supervised forecast examples, not merely one row per observed timestamp.

If using a SQL view instead, document why and keep the materialized training snapshot reproducible.

### F. `pm25.model_registry`

Columns:
- `model_name text not null`
- `model_version text not null`
- `algorithm text not null`
- `artifact_uri text not null`
- `artifact_sha256 text`
- `is_active boolean not null default false`
- `target_name text not null`
- `forecast_horizon_hours integer not null`
- `feature_names jsonb not null`
- `training_start timestamptz`
- `training_end timestamptz`
- `validation_metrics jsonb`
- `test_metrics jsonb`
- `baseline_metrics jsonb`
- `training_config jsonb`
- `code_git_sha text`
- `package_versions jsonb`
- `created_at timestamptz not null default now()`
- `__loaded_at timestamptz not null default now()`
- primary key `(model_name, model_version)`

Ensure only one active version per model name, using a transaction or partial unique index.

### G. `pm25.pm25_predictions`

One row per issued forecast, location and target timestamp.

Columns:
- `id bigint generated always as identity primary key`
- `prediction_run_id uuid not null`
- `prefect_flow_run_id text`
- `location_id text not null references pm25.locations(location_id)`
- `issued_at timestamptz not null`
- `target_timestamp timestamptz not null`
- `forecast_horizon_hours integer not null`
- `predicted_pm2_5 double precision not null`
- `model_name text not null`
- `model_version text not null`
- `prediction_status text not null default 'valid'`
- `feature_snapshot jsonb`
- `prediction_interval_lower double precision`
- `prediction_interval_upper double precision`
- `__loaded_at timestamptz not null default now()`

Unique constraint:
`(prediction_run_id, location_id, target_timestamp, model_name, model_version)`

Do not overwrite old forecasts when a new forecast is issued. Keep forecast vintages so users can browse historical predictions and compare forecasts from different issue times.

### H. `pm25.pipeline_runs`

Columns:
- `id bigint generated always as identity primary key`
- `prefect_flow_run_id text unique`
- `prefect_task_run_id text`
- `flow_name text not null`
- `deployment_name text`
- `status text not null`
- `started_at timestamptz`
- `ended_at timestamptz`
- `duration_seconds double precision`
- `location_id text`
- `records_fetched integer`
- `records_inserted integer`
- `records_updated integer`
- `records_rejected integer`
- `retry_count integer`
- `model_version text`
- `error_type text`
- `error_message text`
- `metadata jsonb`
- `__loaded_at timestamptz not null default now()`

### I. `pm25.pipeline_logs`

Columns:
- `id bigint generated always as identity primary key`
- `prefect_flow_run_id text`
- `prefect_task_run_id text`
- `logged_at timestamptz not null`
- `level text not null`
- `flow_name text`
- `task_name text`
- `location_id text`
- `message text not null`
- `details jsonb`
- `__loaded_at timestamptz not null default now()`

Indexes:
- `pipeline_runs(started_at desc)`
- `pipeline_runs(flow_name, status)`
- `pipeline_logs(prefect_flow_run_id, logged_at)`
- `pipeline_logs(logged_at desc)`
- `pm25_predictions(location_id, target_timestamp desc)`
- `pm25_predictions(issued_at desc)`
- observation indexes described above.

## 6.3 Database security

- Keep schema and tables private by default.
- Streamlit server uses server-side Supabase credentials stored in secrets/environment variables.
- Never put service-role credentials in frontend code, Git, screenshots or logs.
- If public read access is later required, expose only carefully designed read-only views and configure RLS/grants intentionally.
- Use the service role only from trusted server-side code.
- Prefer database migrations and least-privilege access.
- Document setup of Supabase project, database URL, project URL and keys.

## 6.4 Supabase connection strategy

Choose one consistent server-side approach:
- Supabase Python client for REST operations, or
- direct PostgreSQL connection using a supported PostgreSQL driver.

Prefer direct PostgreSQL for migrations, bulk upserts and transactional operations if connection details and network access permit. Use the Supabase client for Storage if needed. Do not mix connection approaches arbitrarily.

Implement batched upserts and connection pooling/reuse appropriately. Never make one database request per individual cell/feature row.

---

# 7. Data ingestion and transformation behaviour

## 7.1 Initial backfill

- Fetch 90 days of hourly data for all three locations.
- Keep air-quality and weather ingestion independent so one API failure does not discard the other dataset.
- Normalize all timestamps to UTC.
- Verify response array lengths.
- Join only on exact normalized timestamps unless an explicitly tested tolerance rule is adopted.
- Record missing timestamps and null rates.
- Upsert by the defined unique keys.
- Record API metadata and fetched time.
- Log counts by location and source.

## 7.2 Incremental ingestion

- Fetch a recent overlapping window rather than re-fetching all 90 days every hour.
- Upsert overlapping records to capture upstream revisions.
- Preserve historical rows outside the overlap.
- Record `fetched_at` separately from `source_timestamp`.
- Use `__loaded_at` to identify when a record was loaded into Supabase.

## 7.3 Data validation

Checks:
- Nonnegative PM2.5 and pollutant concentrations where physically applicable.
- Relative humidity in 0–100%.
- Wind speed nonnegative.
- Plausible temperature/pressure ranges, configurable and documented.
- Duplicate location/timestamp/source keys.
- Missing hour gaps.
- Null percentage per variable/location.
- API units consistent between calls.
- Unexpected changes in source domain or temporal resolution.
- Air Quality API request mode is explicit (historical-only versus forecast).
- Historical backfill contains no unintended forecast dates.
- Per-variable distinct-value and unchanged-hour diagnostics, especially for CO2.
- Feature availability at forecast issue time and absence of future-target leakage.
- Feature table has sufficient usable training rows.

Do not assume every pollutant must be non-null. Use a feature availability report and a configurable missingness threshold. Optional features with excessive missingness should be excluded from the model feature set and recorded in model metadata.

---


## 7.4 Live API validation and feature eligibility

Codex must implement a repeatable API validation report for each location and ingestion run. At minimum, calculate per variable:

- Returned unit from `hourly_units`.
- Row count and timestamp coverage.
- Missing count and missing percentage.
- Distinct-value count.
- Standard deviation, minimum and maximum.
- Consecutive unchanged-value percentage for hourly series.
- Distinct-value count by calendar day.
- Duplicate and missing hourly timestamps.
- First and last timestamp.
- Whether returned rows fall before, within or after the requested historical window.

For the Mumbai exploratory request, the user observed:
- 2,328 rows, 97 distinct calendar dates, from 2026-09-05 00:00 to 2026-12-10 23:00 (`Asia/Kolkata`).
- `carbon_dioxide`: 16 missing values (0.687%), 97 unique values overall, mean 472.42 ppm, standard deviation 19.65 ppm, minimum 442 ppm, maximum 542 ppm.
- CO2 had 10–18 unique values per sampled day and 11.13% unchanged consecutive hourly readings.
- Other requested pollutants and PM variables had no missing values in this sample.
- These results are a single-location exploratory check, not a guarantee for Thane or Panvel.

Treat CO2 as an eligible candidate for EDA and feature testing. Do not hardcode its inclusion in the final model. The final inclusion decision must use all three locations' coverage, temporal diagnostics, issue-time availability and validation performance.

### Historical request pattern

For historical backfill, prefer explicit dates and disable forecast rows. Example for a run on 2026-12-06, using the previous 90 completed local calendar days:

```python
shared_params = {
    "latitude": 19.0728,
    "longitude": 72.8826,
    "start_date": "2026-09-07",
    "end_date": "2026-12-05",
    "timezone": "Asia/Kolkata",
}
```

The dates above are an example only. Calculate them dynamically in application code. If using `past_days`, set `forecast_days=0` for historical-only ingestion. For the prediction pipeline, explicitly request forecast coverage and filter to the next 24 target hours.

### Feature availability matrix

Create `docs/FEATURE_AVAILABILITY.md`. This is a required engineering artefact, not merely a short summary table. It must contain **one row per candidate source variable and one row per engineered feature family**. Do not collapse all pollutants into one row or all weather variables into one row.

Codex must populate the matrix from API metadata and validation outputs for Mumbai, Thane and Panvel. Do not mark a variable "available" merely because it appears in an API request: verify that the endpoint returns it, record its unit, inspect its timestamps and quantify missingness. Use statuses such as `verified`, `conditional`, `unavailable`, and `not eligible for v1`.

The matrix must include these columns:

- `feature_name` and `feature_family`
- `unit` (taken from the API response's `hourly_units`, or `derived`)
- `historical_training_source` and endpoint
- `historical_value_semantics` (observation/reanalysis, archived forecast, hindcast, or unknown)
- `inference_source` and endpoint
- `inference_value_semantics` (latest known observation, forecast valid at target time, or derived)
- `available_at_issue_time` (yes/no/conditional)
- `historical_forecast_vintage_reproducible` (yes/no/unknown/not applicable)
- `missing_percentage_by_location` (separate values for Mumbai, Thane and Panvel)
- `temporal_resolution_and_coverage`
- `leakage_risk` and mitigation
- `v1_eligibility` and a concise decision rationale

Start with the following individual candidates. Codex must verify each one rather than assume API support or coverage.

| Candidate variable | Unit to capture | Historical training value | Inference-time value | Initial v1 treatment |
|---|---|---|---|---|
| `pm2_5` | API-reported, expected μg/m³ | Historical target series | Not an input for future target timestamps | Target only; eligible for lag features using values known by issue time |
| `pm10` | API-reported, expected μg/m³ | Historical Air Quality API series | Latest known value/lag; future forecast only if matched historical forecast vintages exist | EDA and lag-feature candidate |
| `carbon_dioxide` | API-reported; observed Mumbai sample was ppm | Historical Air Quality API series | Latest known value/lag; future forecast only if matched historical forecast vintages exist | EDA and lag-feature candidate; validate all locations |
| `carbon_monoxide` | API-reported, observed Mumbai sample μg/m³ | Historical Air Quality API series | Latest known value/lag; future forecast only if matched historical forecast vintages exist | EDA and lag-feature candidate |
| `nitrogen_dioxide` | API-reported, observed Mumbai sample μg/m³ | Historical Air Quality API series | Latest known value/lag; future forecast only if matched historical forecast vintages exist | EDA and lag-feature candidate |
| `sulphur_dioxide` | API-reported, observed Mumbai sample μg/m³ | Historical Air Quality API series | Latest known value/lag; future forecast only if matched historical forecast vintages exist | EDA and lag-feature candidate |
| `ozone` | API-reported | Historical Air Quality API series if returned | Latest known value/lag; future forecast only with matched historical forecast vintages | Optional EDA/lag candidate; verify availability |
| `ammonia` | API-reported | Historical Air Quality API series if returned | Latest known value/lag; future forecast only with matched historical forecast vintages | Optional EDA/lag candidate; verify availability |
| `dust` | API-reported | Historical Air Quality API series if returned | Latest known value/lag; future forecast only with matched historical forecast vintages | Optional EDA/lag candidate; verify availability |
| `aerosol_optical_depth` | API-reported | Historical Air Quality API series if returned | Latest known value/lag; future forecast only with matched historical forecast vintages | Optional EDA/lag candidate; verify availability |
| `methane` | API-reported | Historical Air Quality API series if returned | Latest known value/lag; future forecast only with matched historical forecast vintages | Optional EDA/lag candidate; verify availability |
| `nitrogen_monoxide` | API-reported | Historical Air Quality API series if returned | Latest known value/lag; future forecast only with matched historical forecast vintages | Optional EDA/lag candidate; verify availability |
| `european_aqi` | API-reported index | Historical Air Quality API series if returned | Future forecast index may be returned | EDA only initially; do not use as predictor without proving it does not encode PM2.5/target information |
| `us_aqi` | API-reported index | Historical Air Quality API series if returned | Future forecast index may be returned | EDA only initially; do not use as predictor without proving it does not encode PM2.5/target information |
| `temperature_2m` | API-reported, expected °C | Historical Forecast API; verify semantics and forecast-vintage availability | Forecast valid at target timestamp | Candidate forecast covariate; require compatible training data |
| `relative_humidity_2m` | API-reported, expected % | Historical Forecast API; verify semantics and forecast-vintage availability | Forecast valid at target timestamp | Candidate forecast covariate; require compatible training data |
| `surface_pressure` | API-reported, expected hPa | Historical Forecast API; verify semantics and forecast-vintage availability | Forecast valid at target timestamp | Candidate forecast covariate; require compatible training data |
| `wind_speed_10m` | API-reported, expected km/h unless response says otherwise | Historical Forecast API; verify semantics and forecast-vintage availability | Forecast valid at target timestamp | Candidate forecast covariate; require compatible training data |
| `wind_direction_10m` | API-reported, expected degrees | Historical Forecast API; verify semantics and forecast-vintage availability | Forecast valid at target timestamp | Candidate forecast covariate; encode cyclically |
| `wind_gusts_10m` | API-reported | Historical Forecast API if returned | Forecast valid at target timestamp | Optional forecast covariate |
| `precipitation` | API-reported | Historical Forecast API if returned | Forecast valid at target timestamp | Optional forecast covariate |
| `rain` | API-reported | Historical Forecast API if returned | Forecast valid at target timestamp | Optional forecast covariate; assess redundancy with precipitation |
| `cloud_cover` | API-reported, expected % | Historical Forecast API if returned | Forecast valid at target timestamp | Optional forecast covariate |
| `shortwave_radiation` | API-reported | Historical Forecast API if returned | Forecast valid at target timestamp | Optional forecast covariate |
| `boundary_layer_height` | API-reported | Historical Forecast API if returned | Forecast valid at target timestamp | Optional forecast covariate; verify support and coverage |
| `hour`, `day_of_week`, `day_of_year`, `month`, `weekend` | derived | Derived from target timestamp | Derived from target timestamp | Eligible; deterministic and known at issue time |
| Cyclic hour/day-of-year encodings | derived | Derived from target timestamp | Derived from target timestamp | Eligible; deterministic and known at issue time |
| PM2.5 lags (1, 3, 6, 12, 24 h) | μg/m³ | Shifted historical PM2.5 observations | Latest stored PM2.5 values at or before issue time | Candidate; enforce issue-time cutoff |
| Pollutant lags (CO2, CO, NO2, SO2, PM10, etc.) | Source variable unit | Shifted historical pollutant observations | Latest stored values at or before issue time | Candidate; per-variable coverage and staleness checks |
| Rolling pollutant/PM2.5 statistics | Source variable unit | Rolling windows shifted to issue time | Recomputed from data available at issue time | Candidate; strictly exclude post-issue observations |
| Location identifier | categorical | Configured location ID | Configured location ID | Eligible categorical feature |
| Forecast horizon (1–24 h) | hours | Derived from issue and target timestamps | Derived from issue and target timestamps | Eligible; include or train separate horizon models |

**Critical historical-vintage check for weather:** The Historical Forecast API may provide historical forecast-model values, but Codex must establish whether the returned data can reproduce the forecast vintage that would actually have been available at each simulated issue time. Record the endpoint parameters and semantics. If the exact vintage cannot be reconstructed, label the training feature as a hindcast/proxy and document the resulting train/inference mismatch. Do not describe a hindcast as a true archived operational forecast.

**First-version modelling rule:**
- Use pollutant and PM2.5 lag/context values known at or before the issue timestamp.
- Use target-hour weather forecast covariates only when the historical training values are semantically compatible with inference-time forecasts; otherwise exclude them from the first model or clearly label and evaluate the proxy experiment separately.
- Do not use future pollutant forecasts in v1 unless historical forecast vintages for those exact variables are available for training.
- Do not use future PM2.5 or AQI as predictors.
- EDA inclusion and model inclusion are separate decisions. A high correlation does not override an unavailable-at-issue-time or leakage-risk decision.

The matrix must be generated/refreshed from validation results, reviewed before model training, and versioned alongside the feature schema and model artifact. The feature-building pipeline must fail or explicitly warn when a required feature's availability contract changes.

# 8. Six-hour prediction pipeline

The prediction pipeline runs every six hours.

Steps:
1. Check the active model registry entry.
2. Verify the local artifact exists and its checksum matches.
3. Fetch the latest historical/current context needed for features.
4. Fetch next-24-hour forecast weather covariates for all locations.
5. Fetch pollutant context/lag values available at or before the issue timestamp. Do not use future pollutant forecasts in v1 unless matching historical forecast vintages are documented in `docs/FEATURE_AVAILABILITY.md`.
6. Apply the same feature-engineering logic used for training.
7. Validate feature names, order, units and missingness.
8. Generate 24 hourly PM2.5 predictions per location.
9. Validate outputs (finite, non-null, nonnegative or flag implausible outputs; do not silently clamp without documenting).
10. Persist predictions as a new forecast vintage.
11. Write run metrics and logs to Supabase.
12. Mark run success/failure in `pipeline_runs`.

Expected output count per successful complete run:
`3 locations × 24 target hours = 72 prediction rows`.

A partial location failure should be recorded explicitly. Do not mark the whole run fully successful if a location has failed.

---

# 9. Streamlit application

Build a multipage Streamlit app with three primary pages. Use a clean, professional dashboard design. Keep UI components modular and data access separate from page rendering.

## Page 1: Forecast overview

Purpose: make the next-24-hour PM2.5 forecasts easy to explore geographically and temporally.

### Map
- Show Mumbai, Thane and Panvel.
- Use the exact configured coordinates.
- Render forecast markers at the location coordinates.
- Allow user to select a forecast issue time/run.
- Allow user to select target date/time or forecast horizon.
- Display location, predicted PM2.5 value, target timestamp, forecast issue time and model version in tooltip/popover.
- Use a clear legend and units (`µg/m³`).
- Do not imply that one coordinate represents every neighbourhood in the city.
- If possible, style markers by PM2.5 concentration using clearly labelled bands, but do not invent regulatory thresholds. Use documented thresholds and identify the chosen standard if AQI bands are added.

### KPI cards
- Latest forecast issue time.
- Next-hour predicted PM2.5 by location.
- Maximum predicted PM2.5 in next 24 hours by location.
- Active model version.
- Latest ingestion time.

### Recent trend table
- Show the last three days of observations and/or predictions.
- Clearly distinguish observed/modelled historical PM2.5 from predictions.
- Include timestamp, location, value, source/type, issue time (for predictions) and model version.
- Allow scrolling/pagination.
- Allow browsing historical prediction runs/forecast vintages.
- Default to the latest forecast run but allow selection of older runs.

### Additional chart
- 24-hour forecast line chart per location.
- Optional comparison across all three locations.
- Display timezone as Asia/Kolkata while preserving UTC in database.

## Page 2: Exploratory Data Analysis

Purpose: demonstrate statistical exploration and feature analysis.

### Data controls
- Location selector.
- Date range selector limited to available data.
- Variable selector.
- Dataset/source selector (air quality, weather, joined feature set).
- Clear treatment of missing data.

### Required EDA
1. Dataset overview: rows, columns, data types, missingness and time coverage.
2. Descriptive statistics: mean, median, standard deviation, min/max, quantiles.
3. Univariate charts:
   - PM2.5 distribution/histogram.
   - Box plots by location.
   - Time series.
   - Histograms for selected numeric variables.
4. Bivariate charts:
   - PM2.5 vs temperature.
   - PM2.5 vs humidity.
   - PM2.5 vs wind speed.
   - PM2.5 vs pressure.
   - PM2.5 vs pollutants.
   - Scatter plots with optional trend line.
5. Correlation:
   - Pearson correlation for linear relationships.
   - Spearman correlation for monotonic relationships.
   - Heatmaps for numeric features.
   - Correlation with PM2.5 sorted by absolute magnitude.
   - Compute correlations by location and by season/month where sample size permits.
6. Categorical relationships:
   - Derive categories such as location, hour band, weekday/weekend, month/season.
   - Compare PM2.5 distributions by category.
   - Explain that correlation coefficients apply to numeric encodings and that arbitrary label encoding can create misleading correlations.
   - Use one-hot encoding for categorical model features.
7. Binning:
   - Demonstrate quantile bins and/or domain-informed bins for selected continuous variables.
   - Show bin boundaries and PM2.5 summary per bin.
   - Avoid presenting bins as causal evidence.
8. Feature importance:
   - For linear regression, show standardized coefficients and their signs.
   - Explain coefficient interpretation and multicollinearity limitations.
   - Optionally use permutation importance on held-out chronological data.
   - Do not describe linear coefficients as universally causal or comparable if features are unscaled.
9. Seasonality:
   - Hour-of-day and day-of-week patterns.
   - Monthly/seasonal comparisons only where sample size supports them.
10. Missingness and data-quality visualizations.

Include explanatory text for Pearson vs Spearman and correlation vs causation.

## Page 3: Pipeline monitoring

Purpose: make all orchestration activity visible from Supabase.

Display:
- Pipeline run table with filters for flow, status, location and date.
- Flow run ID.
- Flow/deployment name.
- Start/end time.
- Duration.
- Status.
- Records fetched/inserted/updated/rejected.
- Retry count.
- Model version.
- Error type and safe error summary.
- Task/activity log timeline.
- Log severity filters.
- Run detail view with associated task logs.
- Data-quality check results.
- Latest successful ingestion time.
- Latest successful prediction time.
- Failed run count and recent failure summary.

The page must query Supabase tables, not hardcoded sample data. If no runs exist, show an honest empty state.

---

# 10. Screenshots and evidence

Create:

`docs/screenshots/`

Save genuine screenshots captured from the running application, not mockups or fabricated images.

Suggested evidence:
1. `01_forecast_overview_map.png`
2. `02_forecast_history_table.png`
3. `03_eda_overview.png`
4. `04_correlation_heatmap.png`
5. `05_feature_importance.png`
6. `06_pipeline_runs.png`
7. `07_pipeline_run_detail.png`
8. `08_supabase_schema.png` (only if an actual dashboard screenshot is available)
9. `09_prefect_deployments.png` (only if actual Prefect UI/CLI evidence is available)
10. `10_model_registry.png` (actual registry data)

Add a short `docs/DEMO_EVIDENCE.md` with screenshot descriptions and the exact steps used to reproduce them.

Do not save screenshots containing credentials, tokens, personal account details or sensitive database connection information. Do not claim an external dashboard screenshot exists if it has not been captured.

---

# 11. GitHub repository structure

Use or adapt this structure, preserving existing files:

```text
.
├── README.md
├── pyproject.toml
├── requirements.txt
├── .gitignore
├── .env.example
├── config/
│   ├── locations.yaml
│   ├── settings.yaml
│   └── feature_config.yaml
├── src/
│   └── pm25_forecast/
│       ├── __init__.py
│       ├── config.py
│       ├── logging_config.py
│       ├── api/
│       │   ├── open_meteo_client.py
│       │   ├── air_quality.py
│       │   └── weather.py
│       ├── data/
│       │   ├── normalize.py
│       │   ├── validation.py
│       │   ├── feature_engineering.py
│       │   └── repository.py
│       ├── database/
│       │   ├── connection.py
│       │   └── supabase_repository.py
│       ├── models/
│       │   ├── train.py
│       │   ├── evaluate.py
│       │   ├── predict.py
│       │   ├── registry.py
│       │   └── persistence_baseline.py
│       └── flows/
│           ├── backfill.py
│           ├── ingestion.py
│           ├── features.py
│           ├── training.py
│           ├── prediction.py
│           └── scheduling.py
├── streamlit_app.py
├── app_pages/
│   ├── 1_Forecast_Overview.py
│   ├── 2_EDA.py
│   └── 3_Pipeline_Monitoring.py
├── supabase/
│   └── migrations/
├── artifacts/
│   └── models/
├── docs/
│   ├── IMPLEMENTATION_PLAN.md
│   ├── ARCHITECTURE.md
│   ├── DATA_DICTIONARY.md
│   ├── API_CONTRACTS.md
│   ├── MODEL_CARD.md
│   ├── OPERATIONS_RUNBOOK.md
│   ├── DEMO_EVIDENCE.md
│   └── screenshots/
└── tests/
    ├── unit/
    ├── integration/
    └── fixtures/
```

Add other files only when useful. Keep package structure coherent and avoid unnecessary abstraction.

---

# 12. Environment variables and secrets

Create `.env.example` with placeholders only:

```dotenv
SUPABASE_URL=
SUPABASE_ANON_KEY=
SUPABASE_SERVICE_ROLE_KEY=
SUPABASE_DB_URL=

PREFECT_API_URL=
PREFECT_API_KEY=

APP_ENV=local
APP_TIMEZONE=Asia/Kolkata
LOG_LEVEL=INFO
```

Use only the credentials actually required by the selected connection method. Do not require Prefect Cloud credentials if using a local Prefect server.

Add `.env`, `.venv/`, `venv/`, `__pycache__/`, `.pytest_cache/`, `.streamlit/secrets.toml`, logs, local exports and generated model artifacts to `.gitignore` as appropriate.

For Streamlit secrets, document local setup in `.streamlit/secrets.toml` but never commit the actual file.

---

# 13. Dependencies and local setup

Use a supported Python version and pin compatible package versions. Include at least:

- prefect
- pandas
- numpy
- requests or httpx
- scikit-learn
- scipy
- joblib
- sqlalchemy
- psycopg or the selected Supabase client
- streamlit
- plotly
- pydeck
- pydantic or equivalent settings validation
- python-dotenv
- pytest
- pytest-mock
- ruff

Do not install unnecessary heavyweight ML packages.

Document Windows PowerShell commands, for example:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

Provide commands to:
- Apply database migrations.
- Run historical backfill.
- Start local Prefect server.
- Create/start a local Process work pool and worker.
- Deploy flows.
- Trigger a flow manually.
- Train a model.
- Run predictions.
- Start Streamlit.
- Run tests and linting.

Verify exact Prefect CLI commands against the installed Prefect version before documenting them.

---

# 14. Testing requirements

## Unit tests
- API response parsing.
- Missing/optional variables.
- Timezone normalization.
- Array length validation.
- Feature engineering.
- No future target leakage.
- Feature order parity between training and inference.
- Model artifact checksum.
- Model registry selection.
- Prediction horizon and target timestamps.
- Metric calculations.
- Database upsert key generation.
- Safe log serialization.

## Integration tests
- Supabase connection.
- Migration application.
- Idempotent observation upsert.
- Pipeline run/log persistence.
- Model registry insert/activation.
- Prediction persistence and forecast vintage retention.
- Streamlit data access functions.

Use a test schema or dedicated test Supabase project. Never run destructive integration tests against production tables.

## Acceptance tests
1. All three configured locations can be ingested.
2. Initial historical backfill requests the intended 90-day window.
3. Hourly records are normalized and stored in UTC.
4. Re-running ingestion does not create duplicate observation rows.
5. Every persisted operational row has `__loaded_at`.
6. Missing CO2 or other optional variables are handled and reported.
7. The model trains only after data-quality checks pass.
8. Train/test splitting is chronological.
9. The model is compared with the persistence baseline.
10. A registered model can be loaded by the local Prefect worker.
11. The prediction flow creates up to 72 rows per complete run.
12. Prediction rows include issue time, target time, location and model version.
13. Historical forecast vintages remain queryable.
14. Pipeline logs and run records are visible in Supabase.
15. Streamlit map uses the three configured coordinates.
16. Streamlit EDA page displays Pearson and Spearman correlations.
17. Streamlit monitoring page displays real pipeline records.
18. Screenshots are genuine and saved in the repository.
19. Secrets are absent from Git history/current staged changes.
20. README and operations runbook allow another developer to reproduce the local setup.

---

# 15. Documentation deliverables

`README.md`
- Project overview.
- Architecture diagram.
- Data sources and caveats.
- Setup and run instructions.
- Dashboard screenshots.
- Model summary and evaluation.
- Limitations.

`docs/ARCHITECTURE.md`
- Component architecture.
- Data flow.
- Prefect flow/deployment design.
- Model artifact lifecycle.
- Local worker assumptions.
- Failure handling.

`docs/DATA_DICTIONARY.md`
- Every table and column.
- Data types and units.
- Primary/foreign/unique keys.
- Timestamp definitions.
- `__loaded_at` semantics.
- Source lineage.

`docs/API_CONTRACTS.md`
- Endpoints and parameters.
- Variables and units.
- Optional variable handling.
- Example sanitized response shape.
- Rate-limit/retry behaviour.
- API caveats.

`docs/MODEL_CARD.md`
- Intended use.
- Target/horizon.
- Features.
- Training and evaluation method.
- Metrics and baseline comparison.
- Data lineage.
- Limitations and known bias.
- Model version history.

`docs/OPERATIONS_RUNBOOK.md`
- Local startup.
- Prefect worker.
- Schedule activation/switching.
- Manual flow runs.
- Backfill/recovery.
- Model training/registration.
- Troubleshooting.
- Credential rotation.
- Backup/retention considerations.

`docs/DEMO_EVIDENCE.md`
- Screenshot inventory.
- Reproduction instructions.
- What each screenshot demonstrates.

---

# 16. Implementation phases

Implement in this order. Keep the application runnable at each meaningful milestone.

## Phase 1: Repository and foundation
- Inspect existing repository.
- Create implementation plan.
- Establish package layout.
- Add dependencies/configuration.
- Add `.gitignore` and `.env.example`.
- Add README skeleton.
- Add tests/lint configuration.

## Phase 2: API clients and data profiling
- Implement air-quality and weather clients.
- Test actual API response fields for each location.
- Confirm timestamp alignment, units, CO2 availability and null rates.
- Save sanitized profiling results in docs.
- Do not proceed to model feature design until actual API coverage is understood.

## Phase 3: Supabase schema and ingestion
- Create SQL migrations.
- Create locations seed.
- Implement repository and batched upserts.
- Implement 90-day backfill.
- Implement incremental ingestion.
- Add data-quality checks.
- Verify idempotency and `__loaded_at`.

## Phase 4: Prefect orchestration and logs
- Implement flows and task boundaries.
- Persist flow/task activity to Supabase.
- Configure local Process work pool.
- Implement bootstrap-to-hourly schedule transition.
- Implement six-hour prediction schedule.
- Verify retries, failures and concurrency protection.

## Phase 5: Feature engineering and model
- Build shared training/inference features.
- Prove no future leakage.
- Implement chronological splits.
- Train linear regression baseline.
- Evaluate against persistence baseline.
- Save model artifact and metadata.
- Register model version in Supabase.

## Phase 6: Prediction pipeline
- Fetch future covariates.
- Load registered local artifact.
- Validate features and checksum.
- Generate 24-hour forecasts per location.
- Persist forecast vintages.
- Log run results.

## Phase 7: Streamlit
- Build forecast map and trend page.
- Build EDA page.
- Build pipeline monitoring page.
- Use real Supabase data.
- Add filters, empty states and error handling.

## Phase 8: Evidence, documentation and GitHub
- Capture real screenshots.
- Complete data dictionary, model card and runbook.
- Run all tests and linting.
- Review secrets and Git diff.
- Commit and push to configured GitHub remote.
- Verify pushed commit and provide a concise implementation report.

---

# 17. Decisions and caveats Codex must not silently change

1. Locations are Mumbai, Thane and Panvel with the exact coordinates specified.
2. Historical window is three months (target 90 days), hourly.
3. Target is PM2.5.
4. Requested pollutant features are CO2, CO, NO2 and SO2, with CO2 explicitly subject to live availability validation.
5. Weather features include temperature, relative humidity, pressure and wind; recommended precipitation, wind direction/gusts, cloud cover and solar radiation should be included when supported.
6. Forecast horizon is 24 hourly timestamps per location.
7. Initial model is linear regression, with persistence baseline comparison.
8. Model training is a separate local workflow, not an automatic six-hour retrain.
9. Prediction flow runs every six hours.
10. Ingestion bootstrap runs every five minutes for the first hour, then hourly.
11. Supabase is the central store for observations, features, predictions, model registry metadata, pipeline runs and application logs.
12. Every persisted operational table includes `__loaded_at`.
13. Prefect local Process worker is the initial execution target; Docker is not required.
14. Streamlit has three pages: forecast overview/map, EDA, pipeline monitoring.
15. Genuine screenshots belong in `docs/screenshots/`.
16. Preserve prediction vintages rather than overwriting earlier predictions.
17. Never mix actual future values into forecast features.
18. Clearly label modelled air-quality estimates as modelled, not ground-station truth.

---

# 18. Final completion report

At the end, provide:

- What was implemented.
- Repository tree.
- Supabase migrations/tables created.
- API variable availability findings per location.
- Historical rows ingested per location/source.
- Data-quality findings.
- Prefect deployments and actual schedule configuration.
- Model version and artifact location.
- Chronological evaluation metrics vs persistence baseline.
- Number of predictions generated.
- Streamlit pages implemented.
- Tests/lint results.
- Screenshot paths.
- Git commit SHA and push status.
- Any remaining blockers or unimplemented acceptance criteria.

Never invent values to make the report look complete.
