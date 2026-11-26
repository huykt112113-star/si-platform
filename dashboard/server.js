// Dashboard cho CEO - backend toi gian
const express = require('express');
const axios = require('axios');
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');

const app = express();

// 7. Them cac header bao mat HTTP co ban
app.use(helmet());
app.use(express.json({ limit: '100kb' }));

// 2. Lay cau hinh/secret tu bien moi truong, khong de mac dinh trong code
const SERVICE_SECRET = process.env.DASHBOARD_SECRET;
if (!SERVICE_SECRET) {
  console.error('Thieu bien moi truong DASHBOARD_SECRET');
  process.exit(1);
}

// 1. Gioi han host/cong noi bo (mac dinh 127.0.0.1 thay vi mo toan mang 0.0.0.0)
const GATEWAY = process.env.GATEWAY_URL || 'http://kong:8000';
const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.BIND_HOST || '127.0.0.1';

// 6. Cau hinh Rate Limiting chong spam request
const limiter = rateLimit({
  windowMs: 60 * 1000, // 1 phut
  max: 30, // toi da 30 request/phut
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: 'Qua nhieu yeu cau, vui long thu lai sau' }
});

app.use(limiter);
app.use(express.static('public'));

// Lay tom tat tu Integration Service, di qua Gateway
app.get('/api/summary', async (req, res) => {
  try {
    const { data } = await axios.get(`${GATEWAY}/api/v1/dashboard/summary`, { timeout: 4000 });
    res.json(data);
  } catch (err) {
    res.status(502).json({ error: 'Khong goi duoc Integration Service', detail: err.message });
  }
});

// Nut "Chay kich ban" tren giao dien goi vao day
app.post('/api/run/:scenario', async (req, res) => {
  const s = req.params.scenario;
  try {
    if (s === 'stock') {
      const { data } = await axios.get(`${GATEWAY}/api/v1/products/SKU123/stock`);
      return res.json({ ok: true, result: data });
    }
    if (s === 'order') {
      const { data } = await axios.post(`${GATEWAY}/api/v1/orders`, {
        customerId: 'CUS-001',
        items: [{ sku: 'SKU123', quantity: 2 }]
      });
      return res.json({ ok: true, result: data });
    }
    if (s === 'ratelimit') {
      const codes = [];
      for (let i = 0; i < 30; i++) {
        try {
          const r = await axios.get(`${GATEWAY}/api/v1/products/SKU123/stock`);
          codes.push(r.status);
        } catch (e) { codes.push(e.response?.status || 0); }
      }
      return res.json({ ok: true, result: { codes, so429: codes.filter(c => c === 429).length } });
    }
    res.status(400).json({ error: 'Kich ban khong hop le' });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.response?.data || err.message });
  }
});

app.listen(PORT, HOST, () => console.log(`[dashboard] dang chay tai http://${HOST}:${PORT}`));
