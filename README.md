# cold-chain-weather.fleet-input

**Condense custom input connector #3: fleet metadata database → Kafka.**

Polls a relational database (Postgres) for vehicle / driver / cargo / route metadata and produces a
`vehicle-meta` message per vehicle **when it changes** (plus a periodic full refresh so late joiners converge).
The SQL is configuration: point `FLEET_QUERY` at any table or view that returns the columns below.

```
Postgres (fleet_vehicle_meta view)  ──►  [this connector]  ──►  cw.fleet.meta
```

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgres://cw:cw@localhost:5432/fleet` | Connection string (store as a secret in Condense) |
| `DATABASE_SSL` | `false` | `true` for TLS (`DATABASE_SSL_REJECT_UNAUTHORIZED=false` for a private CA) |
| `DB_SCHEMA` | – | Use when the database is **shared with other apps**: the tables are created in (and read from) this schema, e.g. `cold_chain`, so they can never clash with or touch another app's tables. Needs `CREATE` permission on the database |
| `AUTO_INIT_DB` | `false` | POC convenience. `true`: create the schema on start and seed the 3 demo vehicles if the `vehicles` table is empty (existing rows are never overwritten, so DB edits survive restarts). `reseed`: restore the demo values on every start. Leave off for a real fleet database. SQL is in [`sql/`](sql) |
| `FLEET_QUERY` | `SELECT * FROM fleet_vehicle_meta` | Must return the columns below |
| `POLL_SEC` | `15` | Change-detection interval |
| `REFRESH_SEC` | `300` | Re-emit everything this often |
| `TOPIC_META` | `cw.fleet.meta` | Output topic |
| `KAFKA_*`, `HEALTH_PORT` | – | Same as other connectors |

Required columns: `vehicle_id, plate, model, driver_name, driver_phone, cargo_desc, cargo_category, cargo_sensitivity (1-5), temp_min_c, temp_max_c, cargo_value_usd, route_id, route_name, route_waypoints (jsonb [{name,lat,lon}]), updated_at`.
The schema and seed live in [cold-chain-weather.data-sources](../cold-chain-weather.data-sources/sql).

## Run

```bash
npm install
DATABASE_URL=postgres://cw:cw@localhost:5433/fleet KAFKA_BROKERS=localhost:19092 KAFKA_AUTO_CREATE_TOPICS=true npm start
```

Try it: `UPDATE cargo SET temp_max_c = 6 WHERE vehicle_id = 'CW-TRK-101';`. Within `POLL_SEC` a new message is published and the transform picks up the tighter safe range.
