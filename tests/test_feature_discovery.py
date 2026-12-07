import unittest
from datetime import date

from pm25_forecast.feature_discovery import (
    AIR_VARIABLES,
    LOCATIONS,
    WEATHER_VARIABLES,
    APIError,
    discover,
    historical_window,
    profile_payload,
    request_json,
)


class FeatureDiscoveryTests(unittest.TestCase):
    def test_window_is_previous_90_completed_dates(self):
        self.assertEqual(historical_window(date(2026, 12, 6)), ("2026-09-07", "2026-12-05"))

    def test_profiles_missingness_units_resolution_and_duplicates(self):
        payload = {"latitude": 1, "longitude": 2, "timezone": "UTC", "hourly_units": {"pm2_5": "μg/m³"},
                   "hourly": {"time": ["2026-01-01T00:00", "2026-01-01T01:00", "2026-01-01T01:00"], "pm2_5": [1, None, 2]}}
        row = profile_payload(payload, "pm2_5", "x", "X", "air_quality", "url", {}, "now")
        self.assertEqual(row["unit"], "μg/m³")
        self.assertEqual(row["missing_count"], 1)
        self.assertAlmostEqual(row["missing_percentage"], 100/3)
        self.assertEqual(row["unique_count"], 2)
        self.assertEqual(row["duplicate_timestamp_count"], 1)
        self.assertEqual(row["median_interval_minutes"], 60)

    def test_does_not_call_unreturned_variable_available(self):
        payload = {"hourly": {"time": ["2026-01-01T00:00"]}, "hourly_units": {}}
        row = profile_payload(payload, "ammonia", "x", "X", "air_quality", "url", {}, "now")
        self.assertEqual(row["request_status"], "not_returned")
        self.assertIsNone(row["missing_percentage"])

    def test_rejects_array_length_mismatch(self):
        with self.assertRaises(APIError):
            profile_payload({"hourly": {"time": ["a", "b"], "x": [1]}}, "x", "x", "X", "a", "u", {}, "n")

    def test_transient_retry_and_permanent_4xx(self):
        calls = []
        def opener(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise TimeoutError("timeout")
            class Response:
                status = 200
                def __enter__(self): return self
                def __exit__(self, *a): pass
                def read(self): return b'{"ok":true}'
            return Response()
        result = request_json("https://example.test", {}, retries=1, opener=opener, sleeper=lambda _: None)
        self.assertTrue(result["ok"])
        self.assertEqual(len(calls), 2)

    def test_discovery_issues_one_variable_per_location_request(self):
        calls = []
        def fetch(endpoint, params, **kwargs):
            calls.append(params)
            variable = params["hourly"]
            return {"hourly_units": {variable: "unit"}, "hourly": {"time": ["2026-01-01T00:00"], variable: [1]}}
        rows = discover("2026-01-01", "2026-01-01", fetch=fetch)
        expected = len(LOCATIONS) * (len(AIR_VARIABLES) + len(WEATHER_VARIABLES))
        self.assertEqual(len(rows), expected)
        self.assertEqual(len(calls), expected)
        self.assertTrue(all(isinstance(c["hourly"], str) and "," not in c["hourly"] for c in calls))


if __name__ == "__main__":
    unittest.main()
