"""Minimal issue-time-safe calendar feature contract for the baseline model."""
from __future__ import annotations

from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

NUMERIC_FEATURES = [
    "hour", "day_of_week", "day_of_year", "month", "is_weekend",
    "hour_sin", "hour_cos", "day_of_year_sin", "day_of_year_cos",
    "forecast_horizon_hours",
]
CATEGORICAL_FEATURES = ["location_id"]
FEATURE_COLUMNS = NUMERIC_FEATURES + CATEGORICAL_FEATURES


def calendar_features(target_timestamp: pd.Series, location_id: pd.Series,
                      forecast_horizon_hours: pd.Series,
                      timezone_name: str = "Asia/Kolkata") -> pd.DataFrame:
    target = pd.to_datetime(target_timestamp, utc=True).dt.tz_convert(ZoneInfo(timezone_name))
    hour = target.dt.hour
    day_of_year = target.dt.day_of_year
    return pd.DataFrame({
        "hour": hour.astype(int),
        "day_of_week": target.dt.day_of_week.astype(int),
        "day_of_year": day_of_year.astype(int),
        "month": target.dt.month.astype(int),
        "is_weekend": (target.dt.day_of_week >= 5).astype(int),
        "hour_sin": np.sin(2 * np.pi * hour / 24),
        "hour_cos": np.cos(2 * np.pi * hour / 24),
        "day_of_year_sin": np.sin(2 * np.pi * day_of_year / 365.25),
        "day_of_year_cos": np.cos(2 * np.pi * day_of_year / 365.25),
        "forecast_horizon_hours": pd.to_numeric(forecast_horizon_hours).astype(int),
        "location_id": location_id.astype(str).to_numpy(),
    }, index=target.index)[FEATURE_COLUMNS]


def build_supervised_examples(observations: pd.DataFrame, max_horizon: int = 24) -> pd.DataFrame:
    """Create issue-time rows and future labels; future values are target only."""
    rows = []
    for location_id, group in observations.groupby("location_id", sort=True):
        group = group.sort_values("source_timestamp").reset_index(drop=True)
        times = pd.to_datetime(group["source_timestamp"], utc=True)
        values = group["pm2_5"].to_numpy(dtype=float)
        units = group["unit"].iloc[0] if "unit" in group else "μg/m³"
        for horizon in range(1, max_horizon + 1):
            n = len(group) - horizon
            if n <= 0:
                continue
            issue_times = times.iloc[:n].reset_index(drop=True)
            target_times = times.iloc[horizon:horizon+n].reset_index(drop=True)
            context = calendar_features(target_times, pd.Series([location_id] * n), pd.Series([horizon] * n))
            context.insert(0, "issue_timestamp", issue_times)
            context.insert(1, "target_timestamp", target_times)
            context.insert(2, "target_pm2_5", values[horizon:])
            context.insert(3, "last_known_pm2_5", values[:n])
            context.insert(4, "target_unit", units)
            rows.append(context)
    if not rows:
        raise ValueError("Insufficient historical observations to build forecast examples")
    result = pd.concat(rows, ignore_index=True).sort_values(["issue_timestamp", "location_id", "forecast_horizon_hours"]).reset_index(drop=True)
    return result
