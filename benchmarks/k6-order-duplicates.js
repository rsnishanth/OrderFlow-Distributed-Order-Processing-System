import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/+$/, '');
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod-load-1';
const VUS = Number(__ENV.VUS || 50);
const TOTAL_REQUESTS = Number(__ENV.TOTAL_REQUESTS || 10000);
const UNIQUE_KEYS = Number(__ENV.UNIQUE_KEYS || 100);
const RUN_ID = __ENV.RUN_ID || 'dup1';

const REQUESTS_PER_KEY = Math.floor(TOTAL_REQUESTS / UNIQUE_KEYS);
const EXPECTED_REPLAYS = TOTAL_REQUESTS - UNIQUE_KEYS;

const ordersCreated201 = new Counter('orders_created_201');
const ordersReplayed200 = new Counter('orders_replayed_200');
const ordersFailedOther = new Counter('orders_failed_other');

let loggedErrors = 0;

export const options = {
  scenarios: {
    duplicates: {
      executor: 'shared-iterations',
      vus: VUS,
      iterations: TOTAL_REQUESTS,
      maxDuration: '10m',
    },
  },
  summaryTrendStats: ['min', 'avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    orders_created_201: [`count==${UNIQUE_KEYS}`],
    orders_replayed_200: [`count==${EXPECTED_REPLAYS}`],
    orders_failed_other: ['count==0'],
  },
};

export default function () {
  const iter = exec.scenario.iterationInTest;
  if (iter === 0) {
    ordersCreated201.add(0);
    ordersReplayed200.add(0);
    ordersFailedOther.add(0);
  }

  const keyIndex = Math.floor(iter / REQUESTS_PER_KEY) % UNIQUE_KEYS;
  const keySuffix = String(keyIndex).padStart(3, '0');
  const idempotencyKey = `dup-${RUN_ID}-key-${keySuffix}`;

  const payload = JSON.stringify({
    customerId: `cust-dup-${keySuffix}`,
    productId: PRODUCT_ID,
    quantity: 1,
  });

  const res = http.post(`${BASE_URL}/api/orders`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey,
    },
    timeout: '30s',
  });

  if (res.status === 201) {
    ordersCreated201.add(1);
  } else if (res.status === 200) {
    ordersReplayed200.add(1);
  } else {
    ordersFailedOther.add(1);
    if (loggedErrors < 5) {
      loggedErrors += 1;
      console.error(`Unexpected response status=${res.status} key=${idempotencyKey} body=${res.body}`);
    }
  }

  check(res, {
    'status is 201 or 200': (r) => r.status === 201 || r.status === 200,
    'body has order id': (r) => {
      try {
        const body = r.json();
        return Boolean(body && body.id);
      } catch (_) {
        return false;
      }
    },
  });
}
