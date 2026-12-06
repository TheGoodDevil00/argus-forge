import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.TARGET_URL || 'http://localhost:9000';
const MODE = __ENV.SCENARIO_MODE || 'steady_c20';
const RUN_ID = __ENV.RUN_ID || `run-${Date.now()}`;
const EMAIL_RATIO = parseFloat(__ENV.EMAIL_RATIO || '0.2');
const REPLAY_POOL_SIZE = parseInt(__ENV.REPLAY_POOL_SIZE || '100', 10);
const BURST_RATE = parseInt(__ENV.BURST_RATE || '2500', 10);
const BASELINE_RPS = parseInt(__ENV.BASELINE_RPS || '350', 10);
const SPIKE_RPS = parseInt(__ENV.SPIKE_RPS || '2800', 10);

function buildOptions() {
  const common = {
    summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)', 'count'],
    noConnectionReuse: false,
    userAgent: 'argus-forge-k6/1.0',
  };

  switch (MODE) {
    case 'warmup':
      return {
        ...common,
        scenarios: {
          warmup: {
            executor: 'constant-vus',
            vus: 10,
            duration: __ENV.DURATION || '5s',
          },
        },
      };
    case 'steady_c20':
      return {
        ...common,
        scenarios: {
          steady_c20: {
            executor: 'constant-vus',
            vus: 20,
            duration: __ENV.DURATION || '20s',
          },
        },
      };
    case 'steady_c32':
      return {
        ...common,
        scenarios: {
          steady_c32: {
            executor: 'constant-vus',
            vus: 32,
            duration: __ENV.DURATION || '20s',
          },
        },
      };
    case 'steady_c64':
      return {
        ...common,
        scenarios: {
          steady_c64: {
            executor: 'constant-vus',
            vus: 64,
            duration: __ENV.DURATION || '20s',
          },
        },
      };
    case 'replay_c64':
      return {
        ...common,
        scenarios: {
          replay_c64: {
            executor: 'constant-vus',
            vus: 64,
            duration: __ENV.DURATION || '15s',
          },
        },
      };
    case 'open_loop_150rps':
      return {
        ...common,
        scenarios: {
          open_loop_150rps: {
            executor: 'constant-arrival-rate',
            rate: parseInt(__ENV.RATE || '150', 10),
            timeUnit: '1s',
            duration: __ENV.DURATION || '20s',
            preAllocatedVUs: 40,
            maxVUs: 120,
          },
        },
      };
    case 'ramping_stress':
      return {
        ...common,
        scenarios: {
          ramping_stress: {
            executor: 'ramping-vus',
            startVUs: 10,
            stages: [
              { duration: '5s', target: 20 },
              { duration: '10s', target: 50 },
              { duration: '10s', target: 100 },
              { duration: '5s', target: 20 },
              { duration: '5s', target: 0 },
            ],
            gracefulRampDown: '2s',
          },
        },
      };
    case 'steady_c128':
      return {
        ...common,
        scenarios: {
          steady_c128: {
            executor: 'constant-vus',
            vus: 128,
            duration: __ENV.DURATION || '20s',
          },
        },
      };
    case 'burst_2500rps':
      return {
        ...common,
        thresholds: {
          http_req_failed: ['rate==0'],
          dropped_iterations: ['count==0'],
          http_req_duration: ['p(99)<100'],
        },
        scenarios: {
          burst_2500rps: {
            executor: 'ramping-arrival-rate',
            startRate: 500,
            timeUnit: '1s',
            preAllocatedVUs: 350,
            maxVUs: 800,
            stages: [
              { target: Math.round(BURST_RATE * 0.6), duration: '5s' },
              { target: BURST_RATE, duration: '5s' },
              { target: BURST_RATE, duration: '30s' },
              { target: 500, duration: '5s' },
            ],
          },
        },
      };
    case 'mixed_burst_2500rps':
      return {
        ...common,
        thresholds: {
          http_req_failed: ['rate==0'],
          dropped_iterations: ['count==0'],
          http_req_duration: ['p(99)<100'],
        },
        scenarios: {
          mixed_burst_2500rps: {
            executor: 'constant-arrival-rate',
            rate: parseInt(__ENV.RATE || String(BURST_RATE), 10),
            timeUnit: '1s',
            duration: __ENV.DURATION || '30s',
            preAllocatedVUs: 350,
            maxVUs: 800,
          },
        },
      };
    case 'spike_profile':
      return {
        ...common,
        thresholds: {
          http_req_failed: ['rate<0.01'],
          dropped_iterations: ['count==0'],
          http_req_duration: ['p(99)<250'],
        },
        scenarios: {
          spike_profile: {
            executor: 'ramping-arrival-rate',
            startRate: BASELINE_RPS,
            timeUnit: '1s',
            preAllocatedVUs: parseInt(__ENV.PREALLOCATED_VUS || '450', 10),
            maxVUs: parseInt(__ENV.MAX_VUS || '1200', 10),
            stages: [
              { target: BASELINE_RPS, duration: __ENV.WARMUP_DURATION || '2m' },
              { target: SPIKE_RPS, duration: __ENV.RAMP_UP_DURATION || '15s' },
              { target: SPIKE_RPS, duration: __ENV.HOLD_DURATION || '2m' },
              { target: BASELINE_RPS, duration: __ENV.RAMP_DOWN_DURATION || '1s' },
              { target: BASELINE_RPS, duration: __ENV.RECOVERY_DURATION || '3m' },
            ],
          },
        },
      };
    default:
      throw new Error(`Unknown SCENARIO_MODE: ${MODE}`);
  }
}

export const options = buildOptions();

export function setup() {
  const needsSeed = MODE === 'replay_c64' || MODE === 'mixed_burst_2500rps';
  if (needsSeed) {
    for (let i = 0; i < REPLAY_POOL_SIZE; i++) {
      const sku = `plan-${i % 5}`;
      const res = http.post(
        `${BASE_URL}/orders`,
        JSON.stringify({ sku, send_email: (i % 10) < Math.round(EMAIL_RATIO * 10) }),
        {
          headers: {
            'Content-Type': 'application/json',
            'Idempotency-Key': `${RUN_ID}-replay-${i}`,
          },
          tags: { name: 'setup_seed' },
        }
      );
      if (res.status !== 201) {
        throw new Error(`Setup seed failed at ${i}: status=${res.status} body=${res.body}`);
      }
    }
  }
  return { seeded: needsSeed };
}

export default function () {
  const seq = (__VU - 1) * 1000000 + __ITER;
  if (MODE === 'mixed_burst_2500rps') {
    const bucket = seq % 100;
    if (bucket >= 90) {
      const hRes = http.get(`${BASE_URL}/healthz`, {
        tags: { name: 'GET /healthz' },
      });
      check(hRes, {
        'healthz 200': (r) => r.status === 200,
        'healthz healthy': (r) => r.body && r.body.indexOf('"healthy":true') !== -1,
      });
      return;
    }
    if (bucket >= 75) {
      const slot = seq % REPLAY_POOL_SIZE;
      const rRes = http.post(
        `${BASE_URL}/orders`,
        JSON.stringify({ sku: `plan-${slot % 5}`, send_email: (slot % 10) < Math.round(EMAIL_RATIO * 10) }),
        {
          headers: {
            'Content-Type': 'application/json',
            'Idempotency-Key': `${RUN_ID}-replay-${slot}`,
          },
          tags: { name: 'POST /orders replay' },
        }
      );
      check(rRes, {
        'status is 201': (r) => r.status === 201,
        'has order_id': (r) => r.body && r.body.indexOf('order_id') !== -1,
      });
      return;
    }
  }

  let idemKey;
  let skuIdx;
  if (MODE === 'replay_c64') {
    const slot = (__VU * 7 + __ITER) % REPLAY_POOL_SIZE;
    idemKey = `${RUN_ID}-replay-${slot}`;
    skuIdx = slot % 5;
  } else {
    idemKey = `${RUN_ID}-${__VU}-${__ITER}`;
    skuIdx = seq % 5;
  }

  const sendEmail = (seq % 10) < Math.round(EMAIL_RATIO * 10);
  const res = http.post(
    `${BASE_URL}/orders`,
    JSON.stringify({ sku: `plan-${skuIdx}`, send_email: sendEmail }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': idemKey,
      },
      tags: { name: 'POST /orders' },
    }
  );

  check(res, {
    'status is 201': (r) => r.status === 201,
    'has order_id': (r) => r.body && r.body.indexOf('order_id') !== -1,
  });
}

export function handleSummary(data) {
  const m = data.metrics;
  const dur = (m.http_req_duration && m.http_req_duration.values) || {};
  const wait = (m.http_req_waiting && m.http_req_waiting.values) || {};
  const reqs = (m.http_reqs && m.http_reqs.values) || {};
  const failed = (m.http_req_failed && m.http_req_failed.values) || {};
  const checks = (m.checks && m.checks.values) || {};
  const dropped = (m.dropped_iterations && m.dropped_iterations.values) || {};

  const summary = {
    mode: MODE,
    run_id: RUN_ID,
    duration_ms: data.state ? data.state.testRunDurationMs : 0,
    total_reqs: reqs.count || 0,
    rps: reqs.rate || 0,
    failed_rate: failed.rate || 0,
    failed_count: failed.passes || 0,
    checks_passed: checks.passes || 0,
    checks_failed: checks.fails || 0,
    dropped_iterations: dropped.count || 0,
    latency_ms: {
      min: dur.min || 0,
      avg: dur.avg || 0,
      p50: dur.med || 0,
      p90: dur['p(90)'] || 0,
      p95: dur['p(95)'] || 0,
      p99: dur['p(99)'] || 0,
      max: dur.max || 0,
    },
    ttfb_ms: {
      p50: wait.med || 0,
      p95: wait['p(95)'] || 0,
      p99: wait['p(99)'] || 0,
    },
  };

  return {
    stdout: `K6_SUMMARY_JSON:${JSON.stringify(summary)}\n`,
  };
}
