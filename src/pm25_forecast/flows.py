"""Prefect orchestration entry points for training and prediction."""
import json
from pathlib import Path
import sys

# Prefect loads entrypoints as scripts, which may omit the repository's src/ directory
# from sys.path even after the deployment pull step installs the editable project.
_SRC_ROOT = str(Path(__file__).resolve().parents[1])
if _SRC_ROOT not in sys.path:
    sys.path.insert(0, _SRC_ROOT)

from prefect import flow, get_run_logger  # noqa: E402

from pm25_forecast.dataops import build_dataops_report  # noqa: E402
from pm25_forecast.predict import predict_and_persist  # noqa: E402
from pm25_forecast.settings import PROJECT_ROOT  # noqa: E402
from pm25_forecast.train import run_training  # noqa: E402


@flow(name="pm25-dataops-preprocessing-eda", log_prints=True)
def dataops_monitoring_flow(
    data_path: str = "data/training/pm25_hourly.csv",
    artifact_dir: str = "artifacts/models/pm25_linear/pm25_linear_v002",
):
    logger = get_run_logger()
    logger.info("Starting PM2.5 preprocessing and EDA run")
    report = build_dataops_report(Path(data_path), Path(artifact_dir))
    logger.info(
        "Validated %d rows across %d locations; missing values: %d",
        report["row_count"],
        report["location_count"],
        sum(report["missing_by_column"].values()),
    )
    logger.info("EDA_REPORT=%s", json.dumps(report, separators=(",", ":")))
    logger.info("Completed PM2.5 preprocessing and EDA run")
    return report


@flow(name="pm25-model-training", log_prints=True)
def model_training_flow():
    logger = get_run_logger()
    result = run_training()
    logger.info("Trained %s", result["model_version"])
    return result


@flow(name="pm25-prediction", log_prints=True)
def pm25_prediction_flow(artifact_dir: str = "artifacts/models/pm25_linear/pm25_linear_v002"):
    logger = get_run_logger()
    model_path = Path(artifact_dir)
    if not model_path.is_absolute():
        model_path = PROJECT_ROOT / model_path
    try:
        from prefect import get_run_context
        run_context = get_run_context()
        prefect_flow_run_id = str(run_context.flow_run.id)
    except RuntimeError:
        prefect_flow_run_id = None
    records = predict_and_persist(
        model_path,
        PROJECT_ROOT / "data/predictions/latest.csv",
        prefect_flow_run_id=prefect_flow_run_id,
    )
    logger.info("Persisted %d PM2.5 predictions", len(records))
    return records
