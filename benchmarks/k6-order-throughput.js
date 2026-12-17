import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/+$/, '');
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod-load-1';
const VUS = Number(__ENV.VUS || 20);
const DURATION = __ENV.DURATION || '60s';
const RUN_ID = __ENV.RUN_ID || 'run1';

const ordersCreated201 = new Counter('orders_created_201');
const ordersReplayed200 = new Counter('orders_replayed_200');
const ordersFailedOther = new Counter('orders_failed_other');

let loggedErrors = 0;

export const options = {
  scenarios: {
    throughput: {
      executor: 'constant-vus',
      vus: VUS,
      duration: DURATION,
    },
  },
  summaryTrendStats: ['min', 'avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    orders_replayed_200: ['count==0'],
    orders_failed_other: ['count==0'],
  },
};

export default function () {
  if (exec.scenario.iterationInTest === 0) {
    ordersCreated201.add(0);
    ordersReplayed200.add(0);
    ordersFailedOther.add(0);
  }

  const idempotencyKey = `load-${RUN_ID}-vu${__VU}-iter${__ITER}`;
  const payload = JSON.stringify({
    customerId: `cust-load-${__VU}`,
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
    'status is 201': (r) => r.status === 201,
    'body has id and PENDING status': (r) => {
      try {
        const body = r.json();
        return Boolean(body && body.id && body.status === 'PENDING');
      } catch (_) {
        return false;
      }
    },
  });
}
