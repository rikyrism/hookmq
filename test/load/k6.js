import http from 'k6/http';
import { check } from 'k6';

const API = __ENV.API || 'http://localhost:8080';
const KEY = __ENV.API_KEY || 'dev-key';
const TYPE = __ENV.EVENT_TYPE || 'load.test';

export const options = {
  scenarios: {
    events: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 200),
      timeUnit: '1s',
      duration: __ENV.DURATION || '2m',
      preAllocatedVUs: 50,
    },
  },
  thresholds: { http_req_duration: ['p(99)<100'], http_req_failed: ['rate<0.001'] },
};

export default function () {
  const res = http.post(`${API}/v1/events`, JSON.stringify({ event_type: TYPE, payload: { at: Date.now() } }), {
    headers: { Authorization: `Bearer ${KEY}`, 'Idempotency-Key': `${__VU}-${__ITER}-${Date.now()}` },
  });
  check(res, { created: (r) => r.status === 201 });
}
