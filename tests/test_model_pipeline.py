import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path

import joblib
import pandas as pd

from pm25_forecast.features import FEATURE_COLUMNS, build_supervised_examples, calendar_features
from pm25_forecast.modeling import chronological_split, make_pipeline, sha256
from pm25_forecast.predict import generate_predictions
from pm25_forecast.training_data import validate_hourly_observations


def sample_observations(hours=240):
    timestamps = pd.date_range("2026-01-01", periods=hours, freq="h", tz="UTC")
    rows = []
    for city_index, location_id in enumerate(("mumbai", "thane", "panvel")):
        for i, timestamp in enumerate(timestamps):
            rows.append({"location_id": location_id, "source_timestamp": timestamp,
                         "pm2_5": 20.0 + city_index + (i % 24) * 0.25 + (i // 24) * 0.1,
                         "unit": "μg/m³"})
    return pd.DataFrame(rows)


class ModelPipelineTests(unittest.TestCase):
    def test_supervised_rows_include_all_horizons_and_no_future_targets_as_features(self):
        examples = build_supervised_examples(sample_observations())
        self.assertEqual(set(examples.forecast_horizon_hours), set(range(1, 25)))
        expected_rows_per_location = sum(240 - horizon for horizon in range(1, 25))
        self.assertEqual(examples.groupby("location_id").size().to_dict(), {"mumbai": expected_rows_per_location, "panvel": expected_rows_per_location, "thane": expected_rows_per_location})
        self.assertNotIn("target_pm2_5", FEATURE_COLUMNS)
        self.assertNotIn("last_known_pm2_5", FEATURE_COLUMNS)
        self.assertEqual(examples.iloc[0].target_timestamp - examples.iloc[0].issue_timestamp, pd.Timedelta(hours=1))

    def test_calendar_features_use_local_time_and_fixed_feature_order(self):
        target = pd.Series(pd.to_datetime(["2026-01-01T00:00:00Z"], utc=True))
        result = calendar_features(target, pd.Series(["mumbai"]), pd.Series([1]))
        self.assertEqual(result.columns.tolist(), FEATURE_COLUMNS)
        self.assertEqual(result.loc[0, "hour"], 5)
        self.assertEqual(result.loc[0, "location_id"], "mumbai")

    def test_chronological_split_purges_targets_crossing_test_boundary(self):
        examples = build_supervised_examples(sample_observations(hours=480))
        train, test, periods = chronological_split(examples)
        self.assertLess(train.issue_timestamp.max(), test.issue_timestamp.min())
        self.assertGreaterEqual(test.issue_timestamp.min() - train.issue_timestamp.max(), pd.Timedelta(hours=25))
        self.assertLess(train.target_timestamp.max(), test.target_timestamp.min())
        self.assertEqual(periods["purge_hours"], "24")

    def test_observation_validator_rejects_duplicate_and_gap(self):
        data = sample_observations(hours=3)
        validate_hourly_observations(data)
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            validate_hourly_observations(pd.concat([data, data.iloc[[0]]], ignore_index=True))
        with self.assertRaisesRegex(ValueError, "Non-hourly"):
            validate_hourly_observations(data.drop(data.index[1]))

    def test_versioned_model_generates_72_vintage_rows(self):
        examples = build_supervised_examples(sample_observations(hours=240))
        model = make_pipeline()
        model.fit(examples[FEATURE_COLUMNS], examples.target_pm2_5)
        with tempfile.TemporaryDirectory() as directory:
            artifact_dir = Path(directory)
            model_path = artifact_dir / "model.joblib"
            joblib.dump(model, model_path)
            metadata = {"feature_names": FEATURE_COLUMNS, "model_name": "pm25_linear", "model_version": "pm25_linear_v001"}
            metadata["artifact_sha256"] = sha256(model_path)
            (artifact_dir / "metadata.json").write_text(json.dumps(metadata))
            issued = datetime(2026, 12, 6, 12, 37, tzinfo=UTC)
            predictions = generate_predictions(artifact_dir, issued_at=issued)
        self.assertEqual(len(predictions), 72)
        self.assertEqual(len({record["prediction_run_id"] for record in predictions}), 1)
        self.assertEqual({record["location_id"] for record in predictions}, {"mumbai", "thane", "panvel"})
        self.assertEqual({record["forecast_horizon_hours"] for record in predictions}, set(range(1, 25)))
        self.assertTrue(all(record["target_timestamp"] > record["issued_at"] for record in predictions))
        self.assertEqual(predictions[0]["issued_at"], issued.isoformat())
        self.assertEqual(predictions[0]["target_timestamp"], "2026-12-06T13:00:00+00:00")
        self.assertTrue(all("target_pm2_5" not in record["feature_snapshot"] for record in predictions))


if __name__ == "__main__":
    unittest.main()
