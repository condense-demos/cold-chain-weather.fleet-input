CREATE TABLE IF NOT EXISTS routes   (route_id TEXT PRIMARY KEY, name TEXT NOT NULL, waypoints JSONB NOT NULL);
CREATE TABLE IF NOT EXISTS drivers  (driver_id TEXT PRIMARY KEY, name TEXT NOT NULL, phone TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS vehicles (vehicle_id TEXT PRIMARY KEY, plate TEXT NOT NULL, model TEXT NOT NULL,
                       driver_id TEXT REFERENCES drivers, route_id TEXT REFERENCES routes,
                       updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS cargo    (vehicle_id TEXT PRIMARY KEY REFERENCES vehicles, description TEXT NOT NULL, category TEXT NOT NULL,
                       sensitivity INT NOT NULL CHECK (sensitivity BETWEEN 1 AND 5),
                       temp_min_c NUMERIC NOT NULL, temp_max_c NUMERIC NOT NULL, value_usd NUMERIC NOT NULL);

-- The one thing the Condense fleet-meta connector queries.
CREATE OR REPLACE VIEW fleet_vehicle_meta AS
SELECT v.vehicle_id, v.plate, v.model,
       d.name AS driver_name, d.phone AS driver_phone,
       c.description AS cargo_desc, c.category AS cargo_category, c.sensitivity AS cargo_sensitivity,
       c.temp_min_c, c.temp_max_c, c.value_usd AS cargo_value_usd,
       r.route_id, r.name AS route_name, r.waypoints AS route_waypoints,
       v.updated_at
FROM vehicles v
JOIN drivers d USING (driver_id)
JOIN cargo   c USING (vehicle_id)
JOIN routes  r USING (route_id);
