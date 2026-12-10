-- Public forecasts are readable by the dashboard through the anon key.
-- No browser-facing role receives write access.
GRANT USAGE ON SCHEMA pm25 TO anon, authenticated;
GRANT SELECT ON pm25.locations, pm25.model_registry, pm25.pm25_predictions TO anon, authenticated;

ALTER TABLE pm25.locations ENABLE ROW LEVEL SECURITY;
ALTER TABLE pm25.model_registry ENABLE ROW LEVEL SECURITY;
ALTER TABLE pm25.pm25_predictions ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS pm25_locations_public_read ON pm25.locations;
CREATE POLICY pm25_locations_public_read ON pm25.locations
    FOR SELECT TO anon, authenticated USING (true);

DROP POLICY IF EXISTS pm25_models_public_read ON pm25.model_registry;
CREATE POLICY pm25_models_public_read ON pm25.model_registry
    FOR SELECT TO anon, authenticated USING (true);

DROP POLICY IF EXISTS pm25_predictions_public_read ON pm25.pm25_predictions;
CREATE POLICY pm25_predictions_public_read ON pm25.pm25_predictions
    FOR SELECT TO anon, authenticated USING (true);
