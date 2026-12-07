"""Train and evaluate the v1 calendar-only PM2.5 linear regression."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from pm25_forecast.features import FEATURE_COLUMNS, build_supervised_examples
from pm25_forecast.modeling import train_and_save
from pm25_forecast.settings import Settings
from pm25_forecast.supabase_repository import register_model
from pm25_forecast.training_data import OUTPUT_PATH, load_hourly_pm25


def write_evaluation_report(metadata: dict, path: Path) -> None:
    metrics = metadata["metrics"]
    comparative_note = (
        "The linear model underperformed the persistence baseline on held-out MAE."
        if metrics["model"]["mae"] > metrics["persistence_baseline"]["mae"]
        else "The linear model had lower held-out MAE than the persistence baseline in this run."
    )
    lines = [
        "# Experimental PM2.5 Linear Regression Evaluation", "",
        "This is an educational end-to-end demonstration model, not a validated air-quality forecasting service. It uses Open-Meteo CAMS modelled grid estimates, not regulatory monitor readings.", "",
        f"- Model: `{metadata['model_version']}`", f"- Source snapshot: `{metadata['source_snapshot']}`",
        f"- Train rows: {metadata['training_rows']:,}; test rows: {metadata['testing_rows']:,}",
        f"- Train issue period: {metadata['training_period']['train_issue_start']} to {metadata['training_period']['train_issue_end']}",
        f"- Test issue period: {metadata['training_period']['test_issue_start']} to {metadata['training_period']['test_issue_end']}",
        f"- Purge: {metadata['training_period']['purge_hours']} hours to prevent forecast target windows crossing into the test period", "",
        "## Features", "", f"`{', '.join(FEATURE_COLUMNS)}`. Calendar features describe target time and are deterministic at issue time. Location is one-hot encoded. Forecast horizon (1–24 hours) is included. No future actual pollutant, AQI, or weather value is used as a predictor.", "",
        "## Overall test metrics", "", "| Metric | Linear regression | Persistence baseline |", "|---|---:|---:|",
    ]
    for key, label in (("mae", "MAE (μg/m³)"), ("rmse", "RMSE (μg/m³)"), ("r2", "R²")):
        lines.append(f"| {label} | {metrics['model'][key]:.4f} | {metrics['persistence_baseline'][key]:.4f} |")
    lines += ["", "## By location", "", "| Location | MAE | RMSE | R² |", "|---|---:|---:|---:|"]
    for location, result in metrics["by_location"].items():
        lines.append(f"| {location} | {result['mae']:.4f} | {result['rmse']:.4f} | {result['r2']:.4f} |")
    lines += ["", "## By forecast horizon", "", "| Horizon (hours) | MAE | RMSE | R² |", "|---:|---:|---:|---:|"]
    for horizon, result in sorted(metrics["by_horizon_hours"].items(), key=lambda item: int(item[0])):
        lines.append(f"| {horizon} | {result['mae']:.4f} | {result['rmse']:.4f} | {result['r2']:.4f} |")
    lines += ["", "## Interpretation and limitations", "", f"{comparative_note} The model is intentionally simple and uses only calendar/time, location, and horizon features. Metrics measure fit to held-out historical API estimates; they do not establish real-world monitor accuracy or real-time forecast skill. The persistence baseline assumes the PM2.5 value at each historical issue timestamp is available then; historical source semantics and issue-time freshness remain unverified. The chronological test set is not used for model selection. No tuning or feature search was performed.", ""]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines), encoding="utf-8")


def run_training(data_path: Path = OUTPUT_PATH, artifacts_root: Path = Path("artifacts/models"), report_path: Path = Path("docs/MODEL_EVALUATION.md")) -> dict:
    observations = load_hourly_pm25(data_path)
    examples = build_supervised_examples(observations)
    _, metadata, artifact_dir = train_and_save(examples, artifacts_root)
    metadata["source_coverage"] = {
        "first_timestamp_utc": observations.source_timestamp.min().isoformat(),
        "last_timestamp_utc": observations.source_timestamp.max().isoformat(),
        "rows_by_location": {str(location): int(count) for location, count in observations.groupby("location_id").size().items()},
        "units_by_location": {str(location): str(unit) for location, unit in observations.groupby("location_id").unit.first().items()},
        "missing_pm2_5_rows": int(observations.pm2_5.isna().sum()),
        "duplicate_location_timestamps": int(observations.duplicated(["location_id", "source_timestamp"]).sum()),
    }
    settings = Settings()
    if settings.supabase_url and settings.supabase_service_role_key:
        register_model(metadata, str(artifact_dir.resolve()))
        metadata["supabase_registry_status"] = "registered"
    else:
        metadata["supabase_registry_status"] = "not registered: Supabase credentials are not configured"
    (artifact_dir / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    write_evaluation_report(metadata, report_path)
    print(json.dumps({"model_version": metadata["model_version"], "artifact_dir": str(artifact_dir), "metrics": metadata["metrics"]}, indent=2))
    return metadata


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=OUTPUT_PATH)
    parser.add_argument("--artifacts-root", type=Path, default=Path("artifacts/models"))
    parser.add_argument("--report", type=Path, default=Path("docs/MODEL_EVALUATION.md"))
    args = parser.parse_args()
    run_training(args.data, args.artifacts_root, args.report)


if __name__ == "__main__":
    main()
