import http from 'k6/http';

export const options = {
    vus: 200,
    duration: '60s',
    summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

const BASE = __ENV.BASE || 'http://localhost:8080/api';

export default function () {
    const id = Math.floor(Math.random() * 50);
    http.get(`${BASE}/products/${id}`);
}