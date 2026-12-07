"""Download and validate the historical PM2.5 training snapshot."""
from __future__ import annotations

import argparse
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import requests

from pm25_forecast.feature_discovery import AIR_URL, LOCATIONS

DEFAULT_START = "2026-09-07"
DEFAULT_END = "2026-12-05"
OUTPUT_PATH = Path("data/training/pm25_hourly.csv")


def fetch_hourly_pm25(start_date: str = DEFAULT_START, end_date: str = DEFAULT_END,
                      output_path: Path = OUTPUT_PATH, timeout: float = 30) -> pd.DataFrame:
    """Fetch one target series per location and save a source-faithful CSV snapshot."""
    fetched_at = datetime.now(UTC).isoformat()
    frames = []
    for location_id, (name, latitude, longitude) in LOCATIONS.items():
        response = requests.get(AIR_URL, params={
            "latitude": latitude, "longitude": longitude,
            "start_date": start_date, "end_date": end_date,
            "timezone": "UTC", "hourly": "pm2_5",
        }, timeout=timeout)
        response.raise_for_status()
        payload = response.json()
        if payload.get("error"):
            raise RuntimeError(f"Open-Meteo rejected the {location_id} request: {payload.get('reason', 'unknown reason')}")
        hourly = payload.get("hourly") or {}
        times, values = hourly.get("time"), hourly.get("pm2_5")
        units = (payload.get("hourly_units") or {}).get("pm2_5")
        if not isinstance(times, list) or not isinstance(values, list) or len(times) != len(values):
            raise ValueError(f"Malformed PM2.5 response for {location_id}: hourly time/value arrays are missing or mismatched")
        if not units:
            raise ValueError(f"Open-Meteo did not report a PM2.5 unit for {location_id}")
        frames.append(pd.DataFrame({
            "location_id": location_id, "location_name": name,
            "source_timestamp": pd.to_datetime(times, utc=True),
            "pm2_5": pd.to_numeric(values, errors="coerce"),
            "unit": units, "source": "open_meteo_cams",
            "source_endpoint": AIR_URL, "fetched_at": fetched_at,
        }))
    data = pd.concat(frames, ignore_index=True).sort_values(["location_id", "source_timestamp"])
    validate_hourly_observations(data)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    data.to_csv(output_path, index=False)
    return data


def validate_hourly_observations(data: pd.DataFrame) -> None:
    required = {"location_id", "source_timestamp", "pm2_5"}
    missing = required - set(data.columns)
    if missing:
        raise ValueError(f"Missing required observation columns: {sorted(missing)}")
    if data.empty:
        raise ValueError("Historical PM2.5 dataset is empty")
    if data["pm2_5"].isna().any():
        raise ValueError("Historical PM2.5 contains missing values; discovery data showed complete coverage, so inspect the API response")
    if data.duplicated(["location_id", "source_timestamp"]).any():
        raise ValueError("Duplicate location/timestamp records found")
    for location_id in LOCATIONS:
        subset = data.loc[data.location_id == location_id].sort_values("source_timestamp")
        if subset.empty:
            raise ValueError(f"No observations found for {location_id}")
        gaps = subset["source_timestamp"].diff().dropna()
        if not gaps.eq(pd.Timedelta(hours=1)).all():
            raise ValueError(f"Non-hourly or missing timestamps found for {location_id}")
        if not pd.api.types.is_numeric_dtype(subset["pm2_5"]):
            raise ValueError(f"PM2.5 values are not numeric for {location_id}")


def load_hourly_pm25(path: Path = OUTPUT_PATH) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Training data not found at {path}. Fetch it with: uv run python -m src.pm25_forecast.training_data")
    data = pd.read_csv(path, parse_dates=["source_timestamp", "fetched_at"])
    data["source_timestamp"] = pd.to_datetime(data["source_timestamp"], utc=True)
    validate_hourly_observations(data)
    return data


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", default=DEFAULT_START)
    parser.add_argument("--end-date", default=DEFAULT_END)
    parser.add_argument("--output", type=Path, default=OUTPUT_PATH)
    args = parser.parse_args()
    data = fetch_hourly_pm25(args.start_date, args.end_date, args.output)
    print(f"Saved {len(data)} observations ({data.location_id.nunique()} locations) to {args.output}")


if __name__ == "__main__":
    main()
