// Shared runtime helpers: config, logging, Kafka wiring, health endpoint.
// Deliberately tiny so the connector logic stays the focus of each repo.
import http from 'node:http';
import kafkajs from 'kafkajs';
const { Kafka, logLevel, ConfigResourceTypes } = kafkajs;

export const env = (name, def) => (process.env[name] !== undefined && process.env[name] !== '' ? process.env[name] : def);
export const envNum = (name, def) => Number(env(name, def));
export const envBool = (name, def = false) => String(env(name, def)).toLowerCase() === 'true';

const SERVICE = env('SERVICE_NAME', 'fleet-input');
export const log = (level, msg, extra = {}) =>
  console.log(JSON.stringify({ t: new Date().toISOString(), level, svc: SERVICE, msg, ...extra }));

/** Per-event streaming logs (topic/partition/offset). Set LOG_EVENTS=false to keep only lifecycle + stats lines. */
export const LOG_EVENTS = envBool('LOG_EVENTS', true);
/** Log the broker acknowledgement of a produce call: proof the events landed in Kafka. */
export const logProduced = (topic, acks, count, extra = {}) => {
  if (!LOG_EVENTS || !acks?.length) return;
  const parts = acks.map((a) => `p${a.partition}@${a.baseOffset}`);
  log('info', 'PRODUCED to kafka', { topic, count, acks: parts.join(','), ...extra });
};

export function kafka(clientId) {
  const brokers = env('KAFKA_BROKERS', 'localhost:9092').split(',').map((s) => s.trim());
  const mechanism = env('KAFKA_SASL_MECHANISM', '');
  return new Kafka({
    clientId: env('KAFKA_CLIENT_ID', clientId),
    brokers,
    ssl: envBool('KAFKA_SSL', false),
    sasl: mechanism ? { mechanism, username: env('KAFKA_USERNAME'), password: env('KAFKA_PASSWORD') } : undefined,
    logLevel: logLevel.WARN,
    retry: { retries: 12, initialRetryTime: 300 },
  });
}

/** Local/dev convenience. In Condense, topics are provisioned by the platform. */
export async function ensureTopics(k, topics) {
  if (!envBool('KAFKA_AUTO_CREATE_TOPICS', false)) return;
  const admin = k.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const missing = topics.filter((t) => !existing.has(t));
    if (missing.length) await admin.createTopics({ topics: missing.map((topic) => ({ topic, numPartitions: 1 })), waitForLeaders: true });
  } catch (e) {
    log('warn', 'topic bootstrap skipped (another component probably created it)', { err: String(e) });
  } finally {
    await admin.disconnect();
  }
}

/** Block until all topics exist (they are created by the platform as upstream components deploy). Deploy order then doesn't matter. */
export async function waitForTopics(k, topics, { pollMs = 5000, timeoutMs = 0 } = {}) {
  const admin = k.admin();
  await admin.connect();
  const started = Date.now();
  let warned = false;
  try {
    for (;;) {
      const existing = new Set(await admin.listTopics());
      const missing = topics.filter((t) => !existing.has(t));
      if (!missing.length) return;
      if (!warned || (Date.now() - started) % 60000 < pollMs) log('warn', 'waiting for topics to be created', { missing });
      warned = true;
      if (timeoutMs && Date.now() - started > timeoutMs) throw new Error(`topics not found: ${missing.join(',')}`);
      await sleep(pollMs);
    }
  } finally {
    await admin.disconnect();
  }
}

/** Liveness/readiness probe for container platforms. */
export function startHealth(getStatus = () => ({})) {
  const port = envNum('HEALTH_PORT', 8080);
  http
    .createServer((req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, service: SERVICE, ...getStatus() }));
    })
    .listen(port, () => log('info', 'health endpoint up', { port }));
}

export function onShutdown(fn) {
  let done = false;
  const h = async (sig) => {
    if (done) return;
    done = true;
    log('info', `shutting down (${sig})`);
    try { await fn(); } catch (e) { log('error', 'shutdown error', { err: String(e) }); }
    process.exit(0);
  };
  process.on('SIGINT', () => h('SIGINT'));
  process.on('SIGTERM', () => h('SIGTERM'));
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * POC housekeeping: cap how long (and how much) each topic keeps, so the demo never grows without bound.
 * Best effort and idempotent: waits for the platform to create the topics, applies the limits once, then stops.
 * Needs permission to alter topic configs; if the platform refuses, set the same values in the Condense topic settings.
 * Disable with TOPIC_RETENTION_MS=0. State topics are re-published every POLL_SEC/REFRESH_SEC, so keep retention well above those.
 */
export function enforceRetention(k, topics) {
  const retentionMs = envNum('TOPIC_RETENTION_MS', 3600000);
  if (!retentionMs) return;
  const entries = [
    { name: 'cleanup.policy', value: 'delete' },
    { name: 'retention.ms', value: String(retentionMs) },
    { name: 'retention.bytes', value: String(envNum('TOPIC_RETENTION_BYTES', 52428800)) },
    { name: 'segment.ms', value: String(envNum('TOPIC_SEGMENT_MS', 600000)) },
  ];
  const pending = new Set(topics);
  let warned = false;
  const attempt = async () => {
    const admin = k.admin();
    try {
      await admin.connect();
      const existing = new Set(await admin.listTopics());
      for (const t of [...pending]) {
        if (!existing.has(t)) continue;
        await admin.alterConfigs({ validateOnly: false, resources: [{ type: ConfigResourceTypes.TOPIC, name: t, configEntries: entries }] });
        pending.delete(t);
        log('info', 'RETENTION applied', { topic: t, retentionMs, retentionBytes: entries[2].value });
      }
    } catch (e) {
      if (!warned) { warned = true; log('warn', 'could not apply topic retention (set it in Condense topic settings instead)', { err: String(e).slice(0, 200) }); }
    } finally { await admin.disconnect().catch(() => {}); }
    if (pending.size) setTimeout(attempt, 30000).unref();
  };
  setTimeout(attempt, 5000).unref();
}
