// Load for one bridge. Everything is measured in a window that starts after WARMUP seconds.
//   SCENARIO=produce          POST records at RATE requests/s (open model), or as fast as VUS connections allow (RATE=0)
//   SCENARIO=consume          VUS consumers poll, each at RATE polls/s, or without pause (RATE=0)
import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const env = (name, fallback) => __ENV[name] || fallback;
const URL = env('URL', 'http://bridge:8080');
const SCENARIO = env('SCENARIO', 'produce');
const RATE = Number(env('RATE', '0'));
const VUS = Number(env('VUS', '50'));
const RECORDS = Number(env('RECORDS', '1'));
const VALUE_BYTES = Number(env('VALUE_BYTES', '1024'));
const TOPIC = env('TOPIC', 'bench');
const PARTITIONS = Number(env('PARTITIONS', '10'));
const WARMUP = Number(env('WARMUP', '20')) * 1000;
const MEASURE = Number(env('MEASURE', '40')) * 1000;
const RUN = env('RUN', 'r');

const V2 = { 'Content-Type': 'application/vnd.kafka.v2+json' };
const JSON_V2 = 'application/vnd.kafka.json.v2+json';

const latency = new Trend('m_latency', true);
const requests = new Counter('m_requests');
const bytes = new Counter('m_bytes');
const failed = new Counter('m_failed');

const open = SCENARIO === 'produce' && RATE > 0;
const total = `${(WARMUP + MEASURE) / 1000 + 3}s`;  // outlives the window, so that the runner can sample its end
export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['min', 'avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max', 'count'],
  scenarios: {
    load: open
      ? { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: total,
          preAllocatedVUs: VUS, maxVUs: VUS, gracefulStop: '5s' }
      : { executor: 'constant-vus', vus: VUS, duration: total, gracefulStop: '5s' },
  },
};

const text = 'abcdefghijklmnopqrstuvwxyz0123456789 ';
const filler = text.repeat(Math.ceil(VALUE_BYTES / text.length));
const body = JSON.stringify({
  records: Array.from({ length: RECORDS }, (_, i) => ({
    key: `key-${i}`,
    value: { id: i, active: true, amount: 12.5, note: filler.slice(0, VALUE_BYTES - 50) },
  })),
});

// Tells the runner when the measured window starts.
export function setup() {
  console.log('LOAD_STARTED');
}

function measure(response, expected) {
  const now = Date.now() - exec.scenario.startTime;
  if (now < WARMUP || now > WARMUP + MEASURE) return;
  requests.add(1);
  if (response.status !== expected) {
    failed.add(1);
    return;
  }
  latency.add(response.timings.duration);
  bytes.add(Number(response.headers['Content-Length'] || 0));
}

let base;
let last = 0;
let polls = 0;
// Each consumer reads the first POLLS batches of its partition over and over, never reaching the end.
const POLLS = 150;

function startConsumer() {
  const group = `bench-${RUN}-${exec.vu.idInTest}`;
  const created = http.post(`${URL}/consumers/${group}`,
    JSON.stringify({ name: 'c', format: 'json', 'auto.offset.reset': 'earliest', 'enable.auto.commit': true }), { headers: V2 });
  base = `${URL}/consumers/${group}/instances/c`;
  const partitions = [{ topic: TOPIC, partition: (exec.vu.idInTest - 1) % PARTITIONS }];
  const assigned = http.post(`${base}/assignments`, JSON.stringify({ partitions }), { headers: V2 });
  if (created.status !== 200 || assigned.status !== 204) exec.test.abort(`consumer: ${created.status} ${assigned.status}`);
}

export default function () {
  if (SCENARIO === 'produce') {
    measure(http.post(`${URL}/topics/${TOPIC}`, body, { headers: { 'Content-Type': JSON_V2 } }), 200);
    return;
  }
  if (!base) startConsumer();
  const r = http.get(`${base}/records?timeout=1000`, { headers: { Accept: JSON_V2 } });
  measure(r, 200);
  if (++polls % POLLS === 0) {
    const partitions = [{ topic: TOPIC, partition: (exec.vu.idInTest - 1) % PARTITIONS }];
    http.post(`${base}/positions/beginning`, JSON.stringify({ partitions }), { headers: V2 });
  }
  if (RATE > 0) {
    last = Math.max(last + 1000 / RATE, Date.now());
    sleep(Math.max(0, last - Date.now()) / 1000 + 1 / RATE - Math.min(1 / RATE, r.timings.duration / 1000));
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  const count = (name) => (m[name] ? m[name].values.count : 0);
  return {
    stdout: `RESULT ${JSON.stringify({
      requests: count('m_requests'), failed: count('m_failed'), bytes: count('m_bytes'),
      dropped: count('dropped_iterations'), latency_ms: m.m_latency ? m.m_latency.values : null,
      window_s: MEASURE / 1000,
    })}\n`,
  };
}
