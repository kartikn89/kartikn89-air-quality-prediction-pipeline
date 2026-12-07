"""Supabase persistence for model metadata and forecast vintages."""
from __future__ import annotations

from typing import Any

from pm25_forecast.settings import require_supabase
from supabase import Client, create_client


def get_client() -> Client:
    url, key = require_supabase()
    return create_client(url, key)


def persist_predictions(records: list[dict[str, Any]], client: Client | None = None) -> int:
    if not records:
        return 0
    supabase = client or get_client()
    response = supabase.schema("pm25").table("pm25_predictions").upsert(
        records,
        on_conflict="prediction_run_id,location_id,target_timestamp,model_name,model_version",
    ).execute()
    return len(response.data or records)


def register_model(metadata: dict[str, Any], artifact_uri: str, client: Client | None = None) -> None:
    supabase = client or get_client()
    supabase.schema("pm25").table("model_registry").update({"is_active": False}).eq(
        "model_name", metadata["model_name"]
    ).eq("is_active", True).execute()
    response = supabase.schema("pm25").table("model_registry").upsert({
        "model_name": metadata["model_name"],
        "model_version": metadata["model_version"],
        "algorithm": "LinearRegression",
        "artifact_uri": artifact_uri,
        "artifact_sha256": metadata["artifact_sha256"],
        "is_active": True,
        "target_name": "pm2_5",
        "forecast_horizon_hours": metadata["max_horizon_hours"],
        "feature_names": metadata["feature_names"],
        "training_start": metadata["training_period"]["train_issue_start"],
        "training_end": metadata["training_period"]["train_issue_end"],
        "test_metrics": metadata["metrics"],
        "baseline_metrics": metadata["metrics"]["persistence_baseline"],
        "training_config": {"feature_contract": metadata["feature_semantics"], "training_rows": metadata["training_rows"]},
        "code_git_sha": metadata.get("code_git_sha"),
        "package_versions": metadata["package_versions"],
    }, on_conflict="model_name,model_version").execute()
    if getattr(response, "error", None):
        raise RuntimeError(f"Supabase model registry upsert failed: {response.error}")
