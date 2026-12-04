import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.TARGET_URL || 'http://127.0.0.1:9001';
const RUN_ID = __ENV.RUN_ID || `ec2-chaos-${Date.now()}`;
const MAX_RETRIES = parseInt(__ENV.MAX_RETRIES || '3', 10);
const REQ_TIMEOUT = __ENV.REQ_TIMEOUT || '2000ms';

const retryAttempts = new Counter('client_retry_attempts');
const retryRecoveries = new Counter('client_retry_recoveries');
const unrecoveredFailures = new Counter('client_unrecovered_failures');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)', 'count'],
  scenarios: {
    chaos_retries: {
      executor: 'constant-vus',
      vus: parseInt(__ENV.VUS || '20', 10),
      duration: __ENV.DURATION || '20s',
    },
  },
};

export default function () {
  const idemKey = `${RUN_ID}-${__VU}-${__ITER}`;
  const sku = `plan-${(__VU + __ITER) % 5}`;
  const payload = JSON.stringify({
    sku,
    send_email: ((__VU + __ITER) % 5) === 0,
  });

  let res;
  let recovered = false;
  for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
    if (attempt > 0) {
      retryAttempts.add(1);
      sleep(0.05 * attempt);
    }
    res = http.post(`${BASE_URL}/orders`, payload, {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': idemKey,
      },
      timeout: REQ_TIMEOUT,
      tags: { name: 'POST /orders' },
    });
    if (res.status === 201) {
      if (attempt > 0) {
        retryRecoveries.add(1);
        recovered = true;
      }
      break;
    }
  }

  const ok = check(res, {
    'eventual status 201': (r) => r && r.status === 201,
    'has order_id': (r) => r && r.body && r.body.indexOf('order_id') !== -1,
  });
  if (!ok && !recovered) {
    unrecoveredFailures.add(1);
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  const dur = (m.http_req_duration && m.http_req_duration.values) || {};
  const reqs = (m.http_reqs && m.http_reqs.values) || {};
  const failed = (m.http_req_failed && m.http_req_failed.values) || {};
  const checks = (m.checks && m.checks.values) || {};

  const summary = {
    run_id: RUN_ID,
    total_http_attempts: reqs.count || 0,
    http_rps: reqs.rate || 0,
    http_failed_count: failed.passes || 0,
    client_retry_attempts: (m.client_retry_attempts && m.client_retry_attempts.values.count) || 0,
    client_retry_recoveries: (m.client_retry_recoveries && m.client_retry_recoveries.values.count) || 0,
    unrecovered_failures: (m.client_unrecovered_failures && m.client_unrecovered_failures.values.count) || 0,
    checks_passed: checks.passes || 0,
    checks_failed: checks.fails || 0,
    latency_ms: {
      avg: dur.avg || 0,
      p50: dur.med || 0,
      p95: dur['p(95)'] || 0,
      p99: dur['p(99)'] || 0,
      max: dur.max || 0,
    },
  };

  return {
    stdout: `K6_CHAOS_SUMMARY_JSON:${JSON.stringify(summary)}\n`,
  };
}
