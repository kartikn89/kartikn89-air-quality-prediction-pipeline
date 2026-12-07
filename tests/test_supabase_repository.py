import unittest
from types import SimpleNamespace

from pm25_forecast.supabase_repository import persist_predictions


class FakeTable:
    def __init__(self):
        self.records = None
        self.conflict = None

    def upsert(self, records, on_conflict):
        self.records = records
        self.conflict = on_conflict
        return self

    def execute(self):
        return SimpleNamespace(data=self.records)


class FakeSchema:
    def __init__(self, table):
        self._table = table
        self.name = None

    def table(self, name):
        self.name = name
        return self._table


class FakeClient:
    def __init__(self):
        self.fake_table = FakeTable()
        self.fake_schema = FakeSchema(self.fake_table)

    def schema(self, name):
        self.schema_name = name
        return self.fake_schema


class SupabasePersistenceTests(unittest.TestCase):
    def test_prediction_upsert_uses_idempotent_forecast_vintage_key(self):
        client = FakeClient()
        record = {"prediction_run_id": "run", "location_id": "mumbai", "target_timestamp": "2026-12-07T01:00:00Z",
                  "model_name": "pm25_linear", "model_version": "pm25_linear_v002"}
        count = persist_predictions([record], client=client)
        self.assertEqual(count, 1)
        self.assertEqual(client.schema_name, "pm25")
        self.assertEqual(client.fake_schema.name, "pm25_predictions")
        self.assertEqual(client.fake_table.conflict,
                         "prediction_run_id,location_id,target_timestamp,model_name,model_version")
        self.assertEqual(client.fake_table.records, [record])

    def test_empty_prediction_batch_does_not_require_a_client(self):
        self.assertEqual(persist_predictions([]), 0)


if __name__ == "__main__":
    unittest.main()
