CREATE SCHEMA IF NOT EXISTS pm25;

CREATE TABLE IF NOT EXISTS pm25.locations (
    location_id text PRIMARY KEY,
    location_name text NOT NULL,
    latitude double precision NOT NULL,
    longitude double precision NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    __loaded_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO pm25.locations (location_id, location_name, latitude, longitude)
VALUES
    ('mumbai', 'Mumbai', 19.0728, 72.8826),
    ('thane', 'Thane', 19.2183, 72.9781),
    ('panvel', 'Panvel', 18.9888, 73.1101)
ON CONFLICT (location_id) DO UPDATE SET
    location_name = EXCLUDED.location_name,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude;

CREATE TABLE IF NOT EXISTS pm25.model_registry (
    model_name text NOT NULL,
    model_version text NOT NULL,
    algorithm text NOT NULL,
    artifact_uri text NOT NULL,
    artifact_sha256 text,
    is_active boolean NOT NULL DEFAULT false,
    target_name text NOT NULL,
    forecast_horizon_hours integer NOT NULL,
    feature_names jsonb NOT NULL,
    training_start timestamptz,
    training_end timestamptz,
    validation_metrics jsonb,
    test_metrics jsonb,
    baseline_metrics jsonb,
    training_config jsonb,
    code_git_sha text,
    package_versions jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    __loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model_name, model_version)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_active_pm25_model_per_name
    ON pm25.model_registry (model_name) WHERE is_active;

CREATE TABLE IF NOT EXISTS pm25.pm25_predictions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    prediction_run_id uuid NOT NULL,
    prefect_flow_run_id text,
    location_id text NOT NULL REFERENCES pm25.locations(location_id),
    issued_at timestamptz NOT NULL,
    target_timestamp timestamptz NOT NULL,
    forecast_horizon_hours integer NOT NULL CHECK (forecast_horizon_hours BETWEEN 1 AND 24),
    predicted_pm2_5 double precision NOT NULL,
    model_name text NOT NULL,
    model_version text NOT NULL,
    prediction_status text NOT NULL DEFAULT 'valid',
    feature_snapshot jsonb,
    prediction_interval_lower double precision,
    prediction_interval_upper double precision,
    __loaded_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pm25_predictions_model_fk
        FOREIGN KEY (model_name, model_version)
        REFERENCES pm25.model_registry(model_name, model_version),
    CONSTRAINT pm25_predictions_vintage_unique
        UNIQUE (prediction_run_id, location_id, target_timestamp, model_name, model_version)
);

CREATE INDEX IF NOT EXISTS pm25_predictions_location_target_idx
    ON pm25.pm25_predictions (location_id, target_timestamp DESC);
CREATE INDEX IF NOT EXISTS pm25_predictions_run_idx
    ON pm25.pm25_predictions (prediction_run_id, issued_at DESC);

GRANT USAGE ON SCHEMA pm25 TO service_role;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA pm25 TO service_role;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA pm25 TO service_role;
