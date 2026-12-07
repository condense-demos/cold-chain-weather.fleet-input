// INPUT CONNECTOR #3 — Fleet metadata (database)
// Polls a relational DB, maps each row to a vehicle-meta message and produces it
// when it changes (plus a periodic full refresh so late joiners converge).
// The SQL is configuration, not code: point it at any table/view that returns the same columns.
import pg from 'pg';
import crypto from 'node:crypto';
import { env, envNum, log, enforceRetention, logProduced, LOG_EVENTS, kafka, ensureTopics, startHealth, onShutdown } from './common.js';
import pkg from '../package.json' with { type: 'json' };

const TOPIC = env('TOPIC_META', 'cw.fleet.meta');
const POLL_SEC = envNum('POLL_SEC', 15);
const REFRESH_SEC = envNum('REFRESH_SEC', 300);
const QUERY = env('FLEET_QUERY', 'SELECT * FROM fleet_vehicle_meta');

const ssl = env('DATABASE_SSL', 'false') === 'true' ? { rejectUnauthorized: env('DATABASE_SSL_REJECT_UNAUTHORIZED', 'true') !== 'false' } : undefined;
const pool = new pg.Pool({ connectionString: env('DATABASE_URL', 'postgres://cw:cw@localhost:5432/fleet'), ssl, max: 2 });
const k = kafka('cw-fleet-input');
const producer = k.producer();
const seen = new Map(); // vehicleId -> hash
let lastRefresh = 0, polls = 0, produced = 0, lastError = null;

const toMessage = (row) => ({
  vehicleId: row.vehicle_id,
  plate: row.plate,
  model: row.model,
  driver: { name: row.driver_name, phone: row.driver_phone },
  cargo: {
    description: row.cargo_desc,
    category: row.cargo_category,
    sensitivity: Number(row.cargo_sensitivity),
    tempMinC: Number(row.temp_min_c),
    tempMaxC: Number(row.temp_max_c),
    valueUsd: Number(row.cargo_value_usd),
  },
  route: { id: row.route_id, name: row.route_name, waypoints: row.route_waypoints },
  sourceUpdatedAt: row.updated_at instanceof Date ? row.updated_at.toISOString() : row.updated_at,
});

async function poll() {
  polls++;
  try {
    const { rows } = await pool.query(QUERY);
    if (LOG_EVENTS) log('info', 'queried Postgres', { rows: rows.length });
    const full = Date.now() - lastRefresh > REFRESH_SEC * 1000;
    const out = [];
    for (const row of rows) {
      const msg = toMessage(row);
      const hash = crypto.createHash('sha1').update(JSON.stringify(msg)).digest('hex');
      if (full || seen.get(msg.vehicleId) !== hash) {
        seen.set(msg.vehicleId, hash);
        msg._meta = { producer: pkg.name, version: pkg.version, ingestedAt: new Date().toISOString(), changeType: full ? 'refresh' : 'change' };
        out.push({ key: msg.vehicleId, value: JSON.stringify(msg) });
      }
    }
    if (full) lastRefresh = Date.now();
    if (out.length) {
      const acks = await producer.send({ topic: TOPIC, messages: out });
      produced += out.length;
      for (const o of out) { const v = JSON.parse(o.value); log('info', `FLEET META ${v._meta.changeType}`, { vehicleId: v.vehicleId, driver: v.driver?.name, cargo: v.cargo?.description, safeTempC: `${v.cargo?.tempMinC}..${v.cargo?.tempMaxC}` }); }
      logProduced(TOPIC, acks, out.length);
      log('info', 'published vehicle meta', { n: out.length, full });
    }
    lastError = null;
  } catch (e) {
    lastError = String(e);
    log('error', 'poll failed', { err: lastError });
  }
}

await ensureTopics(k, [TOPIC]);
enforceRetention(k, [TOPIC]);
await producer.connect();
startHealth(() => ({ version: pkg.version, polls, produced, lastError }));
await poll();
const timer = setInterval(poll, POLL_SEC * 1000);
log('info', 'fleet input started', { version: pkg.version, topic: TOPIC, POLL_SEC });
onShutdown(async () => { clearInterval(timer); await producer.disconnect(); await pool.end(); });
