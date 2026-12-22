// Load profile for the benchmark: a daily traffic curve compressed into
// DURATION_MIN minutes, with short bursts to PEAK_RATE on top. The same
// profile runs against every policy (operator, KEDA, fixed).
//
//   k6 run -e BROKERS=kafka:9092 -e TOPIC=orders bench/k6/traffic.js
//
// Rates are messages per second. Each iteration sends BATCH messages, so
// the arrival rate of iterations is rate / BATCH. Needs a k6 binary with
// xk6-kafka (image mostafamoradian/xk6-kafka).
import { Writer, SchemaRegistry, SCHEMA_TYPE_STRING } from "k6/x/kafka";

const BROKERS = (__ENV.BROKERS || "localhost:9092").split(",");
const TOPIC = __ENV.TOPIC || "orders";
const LOW = Number(__ENV.LOW_RATE || 2000);
const HIGH = Number(__ENV.HIGH_RATE || 20000);
const PEAK = Number(__ENV.PEAK_RATE || 50000);
const MINUTES = Number(__ENV.DURATION_MIN || 20);
const BATCH = Number(__ENV.BATCH || 100);
const SEED = Number(__ENV.SEED || 1);
const PAYLOAD = "x".repeat(Number(__ENV.PAYLOAD_BYTES || 100));

// Deterministic pseudo-random numbers (mulberry32), so every run gets the
// same bursts.
function rng(seed) {
  return function () {
    seed |= 0;
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Stages of a ramping-arrival-rate scenario: the curve sampled every 30 s,
// with bursts of 15-40 s every 2-4 minutes.
function stages() {
  const r = rng(SEED);
  const total = MINUTES * 60;
  const out = [];
  const curve = (t) => LOW + (HIGH - LOW) * (0.5 - 0.5 * Math.cos((2 * Math.PI * t) / total));
  const it = (rate) => Math.max(1, Math.round(rate / BATCH));
  let t = 0;
  let nextBurst = 120 + Math.floor(r() * 120);
  while (t < total) {
    if (t >= nextBurst) {
      const len = 15 + Math.floor(r() * 26);
      out.push({ target: it(PEAK), duration: "2s" });
      out.push({ target: it(PEAK), duration: `${len - 2}s` });
      t += len;
      out.push({ target: it(curve(t)), duration: "2s" });
      t += 2;
      nextBurst = t + 120 + Math.floor(r() * 120);
      continue;
    }
    const step = Math.min(30, nextBurst - t, total - t);
    t += step;
    out.push({ target: it(curve(t)), duration: `${step}s` });
  }
  return out;
}

export const options = {
  discardResponseBodies: true,
  scenarios: {
    traffic: {
      executor: "ramping-arrival-rate",
      startRate: Math.round(LOW / BATCH),
      timeUnit: "1s",
      preAllocatedVUs: Number(__ENV.VUS || 50),
      maxVUs: Number(__ENV.MAX_VUS || 400),
      stages: stages(),
    },
  },
  thresholds: {
    kafka_writer_error_count: ["count == 0"],
  },
};

const writer = new Writer({
  brokers: BROKERS,
  topic: TOPIC,
  batchSize: BATCH,
  batchTimeout: 2,
  requiredAcks: 1,
  compression: "lz4",
});
const sr = new SchemaRegistry();
const value = sr.serialize({ data: PAYLOAD, schemaType: SCHEMA_TYPE_STRING });

export default function () {
  const messages = new Array(BATCH);
  for (let i = 0; i < BATCH; i++) {
    messages[i] = { value: value };
  }
  writer.produce({ messages: messages });
}

export function teardown() {
  writer.close();
}
