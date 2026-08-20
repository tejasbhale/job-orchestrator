// k6 load test for job-orchestrator.
//
// Two scenarios (choose with -e SCENARIO=ramp|burst, default ramp), each paired with a
// monitor that samples queue depth from the orchestrator's own metrics while load runs:
//
//   ramp   — ramping arrival rate 5 -> 100 jobs/s. The system's ceiling is the submission
//            rate at which queue depth stops oscillating near zero and starts growing
//            monotonically: submissions outpace (workers x rate limiter x downstream).
//            Read it off the printed queue-depth samples / the Grafana queue panel.
//
//   burst  — 500 jobs in 10 seconds (50/s), then watches the system drain the backlog.
//
// After either scenario, teardown waits for the queue to drain and prints a report computed
// from the orchestrator's Prometheus metrics: dispatch latency percentiles (from histogram
// buckets, as deltas over the run) and rate-limiter rejection counts.
//
// Usage:
//   k6 run loadtest/k6/load-test.js                                   # ramp, local stack
//   k6 run -e SCENARIO=burst loadtest/k6/load-test.js                 # burst, local stack
//   k6 run -e BASE_URL=http://<VM_IP>:8080 -e SCENARIO=burst loadtest/k6/load-test.js
//
// Metrics source:
//   -e METRICS_URLS=url1,url2,...  where to read orchestrator metrics
//      (default BASE_URL/actuator/prometheus). Counters/histograms are SUMMED across URLs,
//      gauges (queue depth) take the MAX — instances share one Redis, so each reports the
//      same depth. Against the local compose stack, include the workers' localhost-mapped
//      metric ports so dispatch latency (which lives in the workers) is covered:
//        -e METRICS_URLS=http://localhost:8080/actuator/prometheus,http://localhost:8081/actuator/prometheus,http://localhost:8082/actuator/prometheus
//      Against a remote VM only the api URL is reachable — queue depth and job counts are
//      exact; read dispatch percentiles off the Grafana latency panel there.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const METRICS_URLS = (__ENV.METRICS_URLS || `${BASE_URL}/actuator/prometheus`).split(',');
const SCENARIO = __ENV.SCENARIO || 'ramp';
// Bare service name -> routed to the configured mock downstream (DOWNSTREAM_DEFAULT_URL).
const TARGET_SERVICE = __ENV.TARGET_SERVICE || 'k6-load-svc';

const queueDepth = new Trend('orchestrator_queue_depth');
const retryPending = new Trend('orchestrator_retry_pending');

const SCENARIOS = {
  ramp: {
    submit: {
      executor: 'ramping-arrival-rate',
      exec: 'submitJob',
      startRate: 5,
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 300,
      stages: [
        { duration: '30s', target: 10 },
        { duration: '30s', target: 25 },
        { duration: '30s', target: 50 },
        { duration: '30s', target: 75 },
        { duration: '30s', target: 100 },
        { duration: '15s', target: 0 },
      ],
    },
    monitor: {
      executor: 'constant-vus',
      exec: 'monitor',
      vus: 1,
      duration: '195s', // covers the ramp + a little drain
    },
  },
  burst: {
    submit: {
      executor: 'constant-arrival-rate',
      exec: 'submitJob',
      rate: Number(__ENV.BURST_RATE || 50),
      timeUnit: '1s',
      duration: __ENV.BURST_DURATION || '10s',
      preAllocatedVUs: 80,
      maxVUs: 200,
    },
    monitor: {
      executor: 'constant-vus',
      exec: 'monitor',
      vus: 1,
      duration: __ENV.MONITOR_DURATION || '60s', // burst + drain window
    },
  },
};

export const options = {
  scenarios: SCENARIOS[SCENARIO],
  thresholds: {
    // The submission API must stay fast and reliable even while the pipeline is saturated —
    // accepting work is the one thing that must not degrade.
    http_req_failed: ['rate<0.01'],
    'http_req_duration{scenario:submit}': ['p(95)<500'],
  },
};

export function submitJob() {
  const res = http.post(
    `${BASE_URL}/jobs`,
    JSON.stringify({
      type: 'k6-load',
      payload: { ts: Date.now() },
      targetService: TARGET_SERVICE,
    }),
    { headers: { 'Content-Type': 'application/json' }, tags: { scenario: 'submit' } },
  );
  check(res, { 'submitted (201)': (r) => r.status === 201 });
}

export function monitor() {
  const m = scrapeMetrics();
  if (m) {
    queueDepth.add(m.gauge('orchestrator_queue_depth'));
    retryPending.add(m.gauge('orchestrator_retry_pending'));
    console.log(
      `[monitor] queue=${m.gauge('orchestrator_queue_depth')} ` +
      `retryPending=${m.gauge('orchestrator_retry_pending')} ` +
      `rateLimited=${m.counter('orchestrator_ratelimit_rejections_total')}`,
    );
  }
  sleep(2);
}

// ---- setup / teardown: report from the orchestrator's own metrics ----------------------

export function setup() {
  const m = scrapeMetrics();
  if (!m) {
    throw new Error(`Cannot scrape ${METRICS_URLS.join(', ')} — is the app up?`);
  }
  return { baseline: m.raws };
}

export function teardown(data) {
  // Let the workers drain the backlog so the report covers the whole run.
  const deadline = Date.now() + 90_000;
  let m = scrapeMetrics();
  while (Date.now() < deadline && m && m.gauge('orchestrator_queue_depth') + m.gauge('orchestrator_retry_pending') > 0) {
    sleep(2);
    m = scrapeMetrics();
  }
  if (!m) return;

  const base = mergedView(data.baseline.map(parsePrometheus));
  const drained = m.gauge('orchestrator_queue_depth') + m.gauge('orchestrator_retry_pending') === 0;

  const dispatched = m.counter('orchestrator_dispatch_latency_seconds_count')
      - base.counter('orchestrator_dispatch_latency_seconds_count');
  const rateLimited = m.counter('orchestrator_ratelimit_rejections_total')
      - base.counter('orchestrator_ratelimit_rejections_total');
  const retries = m.counter('orchestrator_jobs_retries_total')
      - base.counter('orchestrator_jobs_retries_total');
  const completed = m.counter('orchestrator_jobs_transitions_total', 'state="COMPLETED"')
      - base.counter('orchestrator_jobs_transitions_total', 'state="COMPLETED"');
  const deadLettered = m.counter('orchestrator_jobs_transitions_total', 'state="DEAD_LETTERED"')
      - base.counter('orchestrator_jobs_transitions_total', 'state="DEAD_LETTERED"');

  const pcts = histogramPercentiles(base, m, 'orchestrator_dispatch_latency_seconds_bucket', [0.5, 0.95, 0.99]);

  console.log('');
  console.log('================ ORCHESTRATOR REPORT (deltas over this run) ================');
  console.log(`  scenario:              ${SCENARIO}`);
  console.log(`  queue fully drained:   ${drained}`);
  console.log(`  jobs completed:        ${completed}`);
  console.log(`  jobs dead-lettered:    ${deadLettered}`);
  console.log(`  dispatches:            ${dispatched}`);
  console.log(`  retries (failures):    ${retries}`);
  console.log(`  rate-limit deferrals:  ${rateLimited}`);
  for (const [q, bound] of pcts) {
    console.log(`  dispatch latency p${String(q * 100).padEnd(4)} <= ${bound}`);
  }
  console.log('  (percentiles are histogram upper bounds, aggregated over the run;');
  console.log('   see the Grafana latency panel for the over-time view)');
  console.log('===========================================================================');
}

// ---- tiny Prometheus text-format parser -------------------------------------------------

// Fetches every metrics URL and merges: counters/buckets SUM across instances, gauges MAX
// (instances share one Redis, so each reports the same queue depth).
function scrapeMetrics() {
  const parsed = [];
  for (const url of METRICS_URLS) {
    const res = http.get(url, { tags: { scenario: 'metrics' } });
    if (res.status !== 200) return null;
    parsed.push(parsePrometheus(res.body));
  }
  return mergedView(parsed);
}

function mergedView(parsers) {
  return {
    raws: parsers.map((p) => p.raw),
    counter(name, labelFragment) {
      return parsers.reduce((acc, p) => acc + p.counter(name, labelFragment), 0);
    },
    gauge(name, labelFragment) {
      return Math.max(...parsers.map((p) => p.counter(name, labelFragment)));
    },
    buckets(name) {
      const out = new Map();
      for (const p of parsers) {
        for (const [le, count] of p.buckets(name)) {
          out.set(le, (out.get(le) || 0) + count);
        }
      }
      return out;
    },
  };
}

function parsePrometheus(text) {
  const lines = text.split('\n').filter((l) => l && !l.startsWith('#'));
  return {
    raw: text,
    // first sample whose name (and optional label fragment) matches
    gauge(name, labelFragment) {
      return this.counter(name, labelFragment);
    },
    counter(name, labelFragment) {
      let sum = 0;
      let found = false;
      for (const line of lines) {
        const sp = line.lastIndexOf(' ');
        const key = line.substring(0, sp);
        if (!key.startsWith(name)) continue;
        if (key.length > name.length && key[name.length] !== '{') continue; // e.g. _count vs _sum
        if (labelFragment && !key.includes(labelFragment)) continue;
        sum += Number(line.substring(sp + 1));
        found = true;
      }
      return found ? sum : 0;
    },
    buckets(name) {
      const out = new Map(); // le -> cumulative count
      for (const line of lines) {
        if (!line.startsWith(name)) continue;
        const le = /le="([^"]+)"/.exec(line);
        if (!le) continue;
        const sp = line.lastIndexOf(' ');
        const prev = out.get(le[1]) || 0;
        out.set(le[1], prev + Number(line.substring(sp + 1)));
      }
      return out;
    },
  };
}

function histogramPercentiles(base, end, bucketName, quantiles) {
  const b0 = base.buckets(bucketName);
  const b1 = end.buckets(bucketName);
  // delta per bucket over the run, sorted by le ascending (+Inf last)
  const les = [...b1.keys()].sort((a, b) => {
    const na = a === '+Inf' ? Infinity : Number(a);
    const nb = b === '+Inf' ? Infinity : Number(b);
    return na - nb;
  });
  const total = (b1.get('+Inf') || 0) - (b0.get('+Inf') || 0);
  const out = [];
  for (const q of quantiles) {
    if (total <= 0) {
      out.push([q, 'n/a (no dispatches)']);
      continue;
    }
    const target = q * total;
    let bound = '+Inf';
    for (const le of les) {
      const delta = (b1.get(le) || 0) - (b0.get(le) || 0);
      if (delta >= target) {
        bound = le === '+Inf' ? '+Inf' : `${Number(le) * 1000}ms`;
        break;
      }
    }
    out.push([q, bound]);
  }
  return out;
}
