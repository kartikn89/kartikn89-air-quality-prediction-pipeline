"""Register a checked-in model artifact in the configured Supabase registry."""
from __future__ import annotations

import argparse
from pathlib import Path

from pm25_forecast.predict import load_model
from pm25_forecast.settings import PROJECT_ROOT
from pm25_forecast.supabase_repository import register_model


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--artifact-dir",
        type=Path,
        default=Path("artifacts/models/pm25_linear/pm25_linear_v002"),
    )
    args = parser.parse_args()
    artifact_dir = args.artifact_dir
    if not artifact_dir.is_absolute():
        artifact_dir = PROJECT_ROOT / artifact_dir
    _, metadata = load_model(artifact_dir)
    register_model(metadata, str(artifact_dir))
    print(f"Registered {metadata['model_version']} from {artifact_dir}")


if __name__ == "__main__":
    main()
