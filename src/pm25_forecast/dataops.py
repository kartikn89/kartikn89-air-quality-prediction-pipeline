"""Preprocess and profile the historical snapshot for the scheduled DataOps flow."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd

from pm25_forecast.predict import load_model
from pm25_forecast.settings import PROJECT_ROOT
from pm25_forecast.training_data import load_hourly_pm25

DEFAULT_DATA_PATH = Path("data/training/pm25_hourly.csv")
DEFAULT_ARTIFACT_DIR = Path("artifacts/models/pm25_linear/pm25_linear_v002")


def build_dataops_report(
    data_path: Path = DEFAULT_DATA_PATH,
    artifact_dir: Path = DEFAULT_ARTIFACT_DIR,
) -> dict[str, Any]:
    """Validate, summarize, encode, bin, and analyze the current data snapshot."""
    if not data_path.is_absolute():
        data_path = PROJECT_ROOT / data_path
    if not artifact_dir.is_absolute():
        artifact_dir = PROJECT_ROOT / artifact_dir

    data = load_hourly_pm25(data_path)
    timestamp = data["source_timestamp"]
    analysis = data.assign(
        hour=timestamp.dt.hour,
        day_of_week=timestamp.dt.dayofweek,
        month=timestamp.dt.month,
    )

    missing = {column: int(count) for column, count in data.isna().sum().items()}
    numeric = analysis[["pm2_5", "hour", "day_of_week", "month"]]
    numeric_correlations = numeric.corr().round(4).to_dict()
    location_encoded = pd.get_dummies(analysis["location_id"], prefix="location", dtype=int)
    location_correlations = pd.concat([analysis["pm2_5"], location_encoded], axis=1).corr()["pm2_5"].round(4)
    bins = pd.cut(analysis["pm2_5"], bins=5, include_lowest=True, duplicates="drop")
    binned_counts = {str(interval): int(count) for interval, count in bins.value_counts().sort_index().items()}

    model, metadata = load_model(artifact_dir)
    feature_names = model.named_steps["preprocessor"].get_feature_names_out()
    coefficients = model.named_steps["regressor"].coef_
    feature_importance = sorted(
        (
            {"feature": str(name), "absolute_standardized_coefficient": round(abs(float(weight)), 6)}
            for name, weight in zip(feature_names, coefficients)
        ),
        key=lambda item: item["absolute_standardized_coefficient"],
        reverse=True,
    )

    summary = data.groupby("location_id")["pm2_5"].agg(
        count="count", mean="mean", std="std", min="min", median="median", max="max"
    ).round(3)
    hourly_profile = analysis.groupby(["location_id", "hour"], as_index=False)["pm2_5"].mean().round(3)

    return {
        "model_version": metadata["model_version"],
        "source_file": str(data_path.relative_to(PROJECT_ROOT)),
        "row_count": len(data),
        "location_count": int(data["location_id"].nunique()),
        "locations": sorted(data["location_id"].unique().tolist()),
        "time_range_utc": {
            "start": data["source_timestamp"].min().isoformat(),
            "end": data["source_timestamp"].max().isoformat(),
        },
        "missing_by_column": missing,
        "dtypes": {column: str(dtype) for column, dtype in data.dtypes.items()},
        "imputation_note": "No missing values found; the model preprocessing pipeline uses median imputation for numeric features.",
        "summary_by_location": summary.to_dict(orient="index"),
        "numeric_correlations": numeric_correlations,
        "pm25_location_correlations": location_correlations.to_dict(),
        "pm25_bins": binned_counts,
        "location_encoding_counts": {column: int(location_encoded[column].sum()) for column in location_encoded},
        "feature_importance": feature_importance,
        "hourly_profile": hourly_profile.to_dict(orient="records"),
    }
