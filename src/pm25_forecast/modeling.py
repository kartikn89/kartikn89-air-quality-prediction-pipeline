"""Chronological regression training, evaluation, and artifact utilities."""
from __future__ import annotations

import hashlib
import json
import platform
import subprocess
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from pm25_forecast.features import CATEGORICAL_FEATURES, FEATURE_COLUMNS, NUMERIC_FEATURES

MAX_HORIZON = 24
MODEL_NAME = "pm25_linear"


def make_pipeline() -> Pipeline:
    numeric = Pipeline([("imputer", SimpleImputer(strategy="median")), ("scaler", StandardScaler())])
    categorical = Pipeline([("imputer", SimpleImputer(strategy="most_frequent")), ("onehot", OneHotEncoder(handle_unknown="ignore"))])
    preprocessing = ColumnTransformer([
        ("numeric", numeric, NUMERIC_FEATURES),
        ("categorical", categorical, CATEGORICAL_FEATURES),
    ])
    return Pipeline([("preprocessor", preprocessing), ("regressor", LinearRegression())])


def chronological_split(examples: pd.DataFrame, test_fraction: float = 0.2,
                        purge_hours: int = MAX_HORIZON) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, str]]:
    unique_issues = pd.DatetimeIndex(pd.to_datetime(examples.issue_timestamp, utc=True).unique()).sort_values()
    if len(unique_issues) < 10:
        raise ValueError("Not enough unique issue timestamps for chronological train/test split")
    test_start = unique_issues[int(len(unique_issues) * (1 - test_fraction))]
    train_end_exclusive = test_start - pd.Timedelta(hours=purge_hours)
    issue = pd.to_datetime(examples.issue_timestamp, utc=True)
    target = pd.to_datetime(examples.target_timestamp, utc=True)
    train = examples.loc[(issue < train_end_exclusive) & (target < test_start)].copy()
    test = examples.loc[issue >= test_start].copy()
    if train.empty or test.empty:
        raise ValueError("Chronological split produced an empty train or test set")
    return train, test, {
        "train_issue_start": issue.loc[train.index].min().isoformat(),
        "train_issue_end": issue.loc[train.index].max().isoformat(),
        "test_issue_start": issue.loc[test.index].min().isoformat(),
        "test_issue_end": issue.loc[test.index].max().isoformat(),
        "test_target_start": target.loc[test.index].min().isoformat(),
        "test_target_end": target.loc[test.index].max().isoformat(),
        "purge_hours": str(purge_hours),
        "purged_issue_boundary": train_end_exclusive.isoformat(),
    }


def metric_values(actual: np.ndarray, predicted: np.ndarray) -> dict[str, float]:
    return {
        "mae": float(mean_absolute_error(actual, predicted)),
        "rmse": float(np.sqrt(mean_squared_error(actual, predicted))),
        "r2": float(r2_score(actual, predicted)),
    }


def evaluate_by_group(frame: pd.DataFrame, predicted: np.ndarray, group_col: str) -> dict[str, dict[str, float]]:
    evaluated = frame[["target_pm2_5", group_col]].copy()
    evaluated["prediction"] = predicted
    return {str(key): metric_values(group.target_pm2_5.to_numpy(), group.prediction.to_numpy())
            for key, group in evaluated.groupby(group_col, sort=True)}


def evaluate_model(model: Pipeline, test: pd.DataFrame) -> dict[str, Any]:
    predicted = model.predict(test[FEATURE_COLUMNS])
    actual = test.target_pm2_5.to_numpy()
    baseline = test.last_known_pm2_5.to_numpy()
    return {
        "model": metric_values(actual, predicted),
        "persistence_baseline": metric_values(actual, baseline),
        "by_location": evaluate_by_group(test, predicted, "location_id"),
        "by_horizon_hours": evaluate_by_group(test, predicted, "forecast_horizon_hours"),
        "row_count": len(test),
    }


def next_version(artifacts_root: Path = Path("artifacts/models"), model_name: str = MODEL_NAME) -> str:
    existing = []
    model_root = artifacts_root / model_name
    if model_root.exists():
        for path in model_root.glob(f"{model_name}_v*"):
            if path.is_dir() and path.name.startswith(f"{model_name}_v"):
                try:
                    existing.append(int(path.name.rsplit("v", 1)[1]))
                except ValueError:
                    continue
    return f"{model_name}_v{max(existing, default=0)+1:03d}"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def git_sha() -> str | None:
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def package_versions() -> dict[str, str]:
    packages = ("pm25-forecasting-pipeline", "numpy", "pandas", "scikit-learn", "joblib", "prefect", "supabase", "pydantic-settings")
    versions = {}
    for package in packages:
        try:
            versions[package] = version(package)
        except PackageNotFoundError:
            versions[package] = "not-installed"
    return versions


def train_and_save(examples: pd.DataFrame, artifacts_root: Path = Path("artifacts/models")) -> tuple[Pipeline, dict[str, Any], Path]:
    train, test, periods = chronological_split(examples)
    model = make_pipeline()
    model.fit(train[FEATURE_COLUMNS], train.target_pm2_5)
    metrics = evaluate_model(model, test)
    version = next_version(artifacts_root)
    artifact_dir = artifacts_root / MODEL_NAME / version
    artifact_dir.mkdir(parents=True, exist_ok=False)
    artifact_path = artifact_dir / "model.joblib"
    joblib.dump(model, artifact_path)
    created_at = datetime.now(UTC).isoformat()
    metadata = {
        "model_name": MODEL_NAME, "model_version": version,
        "created_at_utc": created_at,
        "purpose": "experimental educational demonstration; not a validated air-quality forecasting service",
        "estimator": "sklearn.pipeline.Pipeline(ColumnTransformer, LinearRegression)",
        "preprocessing": {"numeric": "median imputation then StandardScaler", "categorical": "most-frequent imputation then OneHotEncoder(handle_unknown=ignore)"},
        "feature_names": FEATURE_COLUMNS,
        "numeric_features": NUMERIC_FEATURES, "categorical_features": CATEGORICAL_FEATURES,
        "target": "PM2.5 at target_timestamp (μg/m³)",
        "feature_semantics": "target-time calendar values are deterministic and known at issue time; no future actual PM2.5, AQI, pollutant or weather value is a predictor",
        "max_horizon_hours": MAX_HORIZON,
        "training_period": periods,
        "training_rows": len(train), "testing_rows": metrics["row_count"],
        "metrics": metrics,
        "source": "Open-Meteo Air Quality API CAMS grid estimates; not regulatory ground-monitor observations",
        "source_snapshot": "data/training/pm25_hourly.csv",
        "training_data_semantics_warning": "historical API response does not establish real-time observation/vintage semantics; issue-time PM2.5 availability is conditional",
        "code_git_sha": git_sha(), "python_version": platform.python_version(), "scikit_learn_version": sklearn.__version__,
        "package_versions": package_versions(),
    }
    metadata["artifact_sha256"] = sha256(artifact_path)
    (artifact_dir / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return model, metadata, artifact_dir
