"""Prefect orchestration entry points for training and prediction."""
from pathlib import Path

from prefect import flow, get_run_logger

from pm25_forecast.predict import predict_and_persist
from pm25_forecast.settings import PROJECT_ROOT
from pm25_forecast.train import run_training


@flow(name="pm25-model-training", log_prints=True)
def model_training_flow():
    logger = get_run_logger()
    result = run_training()
    logger.info("Trained %s", result["model_version"])
    return result


@flow(name="pm25-prediction", log_prints=True)
def pm25_prediction_flow(artifact_dir: str):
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
