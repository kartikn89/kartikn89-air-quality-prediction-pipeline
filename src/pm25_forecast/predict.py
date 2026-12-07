"""Load the versioned baseline and issue 24-hour forecasts for configured locations."""
from __future__ import annotations

import argparse
import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import joblib
import pandas as pd

from pm25_forecast.feature_discovery import LOCATIONS
from pm25_forecast.features import FEATURE_COLUMNS, calendar_features
from pm25_forecast.modeling import sha256
from pm25_forecast.settings import PROJECT_ROOT


def load_model(artifact_dir: Path) -> tuple[Any, dict]:
    artifact_path = artifact_dir / "model.joblib"
    metadata_path = artifact_dir / "metadata.json"
    if not artifact_path.exists() or not metadata_path.exists():
        raise FileNotFoundError(f"Expected model.joblib and metadata.json in {artifact_dir}")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    actual_sha = sha256(artifact_path)
    if actual_sha != metadata.get("artifact_sha256"):
        raise ValueError("Model artifact checksum does not match metadata")
    model = joblib.load(artifact_path)
    if metadata.get("feature_names") != FEATURE_COLUMNS:
        raise ValueError("Saved model feature contract does not match the prediction module")
    return model, metadata


def generate_predictions(artifact_dir: Path, issued_at: datetime | None = None,
                        prefect_flow_run_id: str | None = None) -> list[dict[str, Any]]:
    model, metadata = load_model(artifact_dir)
    issued_at = (issued_at or datetime.now(UTC)).astimezone(UTC)
    run_id = str(uuid.uuid4())
    first_target = issued_at.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    target_times = [first_target + timedelta(hours=h) for h in range(24)]
    rows = []
    for location_id, (location_name, latitude, longitude) in LOCATIONS.items():
        features = calendar_features(pd.Series(target_times), pd.Series([location_id] * 24), pd.Series(range(1, 25)))
        predictions = model.predict(features[FEATURE_COLUMNS])
        for horizon, target_timestamp, feature_row, value in zip(range(1, 25), target_times, features.to_dict("records"), predictions):
            prediction = float(value)
            feature_snapshot = {key: (value.item() if hasattr(value, "item") else value) for key, value in feature_row.items()}
            rows.append({
                "prediction_run_id": run_id,
                "prefect_flow_run_id": prefect_flow_run_id,
                "location_id": location_id,
                "issued_at": issued_at.isoformat(),
                "target_timestamp": target_timestamp.isoformat(),
                "forecast_horizon_hours": horizon,
                "predicted_pm2_5": prediction,
                "model_name": metadata["model_name"],
                "model_version": metadata["model_version"],
                "prediction_status": "valid" if prediction >= 0 else "review_required_negative_prediction",
                "feature_snapshot": {**feature_snapshot, "location_name": location_name, "latitude": latitude, "longitude": longitude},
            })
    return rows


def write_local_predictions(records: list[dict[str, Any]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(records).to_csv(output_path, index=False)


def predict_and_persist(artifact_dir: Path, output_path: Path,
                        skip_supabase: bool = False,
                        prefect_flow_run_id: str | None = None) -> list[dict[str, Any]]:
    records = generate_predictions(artifact_dir, prefect_flow_run_id=prefect_flow_run_id)
    write_local_predictions(records, output_path)
    if not skip_supabase:
        from pm25_forecast.supabase_repository import persist_predictions
        try:
            persist_predictions(records)
        except Exception as exc:
            raise RuntimeError(f"Generated local forecasts at {output_path}, but Supabase persistence failed: {exc}") from exc
    print(f"Generated {len(records)} rows ({len(LOCATIONS)} locations × 24 hours), model {records[0]['model_version']}; local output: {output_path}")
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("data/predictions/latest.csv"))
    parser.add_argument("--skip-supabase", action="store_true", help="Only write local predictions; intended for local tests and credential-free runs")
    args = parser.parse_args()
    artifact_dir = args.artifact_dir if args.artifact_dir.is_absolute() else PROJECT_ROOT / args.artifact_dir
    predict_and_persist(artifact_dir, args.output, args.skip_supabase)


if __name__ == "__main__":
    main()
