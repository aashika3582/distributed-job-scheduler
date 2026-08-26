import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// ============================================================================
// Load Test Configuration
//
// Run with: k6 run tests/load/load_test.js
//
// Measures:
//   - tasks/sec throughput
//   - p50, p95, p99 latency
//   - error rate
//   - queue wait time
// ============================================================================

const tasksSubmitted = new Counter('tasks_submitted');
const tasksFailed = new Counter('tasks_failed');
const errorRate = new Rate('errors');
const submitLatency = new Trend('submit_latency');

const API_BASE = __ENV.API_BASE || 'http://localhost:8080';

export const options = {
  scenarios: {
    // Constant load: 100 VUs for 60 seconds
    constant_load: {
      executor: 'constant-vus',
      vus: 100,
      duration: '60s',
    },
    // Ramp-up test
    // ramp_up: {
    //   executor: 'ramping-vus',
    //   startVUs: 0,
    //   stages: [
    //     { duration: '10s', target: 50 },
    //     { duration: '30s', target: 50 },
    //     { duration: '10s', target: 200 },
    //     { duration: '30s', target: 200 },
    //     { duration: '10s', target: 0 },
    //   ],
    // },
  },
  thresholds: {
    http_req_duration: ['p(95)<500', 'p(99)<1000'],
    errors: ['rate<0.01'],
  },
};

export default function () {
  const payload = JSON.stringify({
    idempotency_key: `load-${Date.now()}-${__VU}-${__ITER}`,
    payload: { action: 'compute', data: Math.random().toString(36) },
    queue: 'default',
    priority: Math.floor(Math.random() * 10) + 1,
    max_retries: 3,
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
    },
  };

  const start = Date.now();
  const res = http.post(`${API_BASE}/jobs`, payload, params);
  const latency = Date.now() - start;

  submitLatency.add(latency);

  check(res, {
    'status is 201': (r) => r.status === 201,
    'status is 200 (idempotent)': (r) => r.status === 200,
    'has job ID': (r) => {
      try {
        return JSON.parse(r.body).id !== undefined;
      } catch {
        return false;
      }
    },
  });

  if (res.status !== 201 && res.status !== 200) {
    tasksFailed.add(1);
    errorRate.add(1);
  } else {
    tasksSubmitted.add(1);
    errorRate.add(0);
  }

  // Optional: poll for job completion
  if (res.status === 201) {
    try {
      const jobId = JSON.parse(res.body).id;
      const deadline = Date.now() + 10000;
      while (Date.now() < deadline) {
        const statusRes = http.get(`${API_BASE}/jobs/${jobId}`);
        const job = JSON.parse(statusRes.body);
        if (job.status === 'completed' || job.status === 'dead_letter') {
          break;
        }
        sleep(0.1);
      }
    } catch (e) {
      // Ignore polling errors
    }
  }
}

export function handleSummary(data) {
  return {
    'tests/load/summary.json': JSON.stringify(data, null, 2),
    stdout: textSummary(data, { indent: ' ', enableColors: true }),
  };
}

function textSummary(data, opts) {
  const metrics = data.metrics;
  let summary = '\n=== Load Test Results ===\n\n';
  summary += `HTTP Requests: ${metrics.http_reqs?.values?.count || 0}\n`;
  summary += `Avg Duration:  ${metrics.http_req_duration?.values?.avg?.toFixed(2) || 0}ms\n`;
  summary += `p95 Duration:  ${metrics.http_req_duration?.values?.['p(95)']?.toFixed(2) || 0}ms\n`;
  summary += `p99 Duration:  ${metrics.http_req_duration?.values?.['p(99)']?.toFixed(2) || 0}ms\n`;
  summary += `Tasks Submitted: ${metrics.tasks_submitted?.values?.count || 0}\n`;
  summary += `Tasks Failed: ${metrics.tasks_failed?.values?.count || 0}\n`;
  summary += `Error Rate: ${((metrics.errors?.values?.rate || 0) * 100).toFixed(2)}%\n`;
  return summary;
}
