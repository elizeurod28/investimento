// server.js — Node.js 18+
// Instale as dependências com: npm install
// Execute com: npm start
import express from 'express';
import cors from 'cors';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const PORT = process.env.PORT || 3000;
const BRAPI_KEY = process.env.BRAPI_API_KEY || '';
const ASAAS_KEY = process.env.ASAAS_API_KEY || '';
const ASAAS_WEBHOOK_TOKEN = process.env.ASAAS_WEBHOOK_TOKEN || '';
const ASAAS_ENV = process.env.ASAAS_ENV || 'sandbox';
const ASAAS_BASE = ASAAS_ENV === 'production'
  ? 'https://api.asaas.com/v3'
  : 'https://api-sandbox.asaas.com/v3';

// ---------- Banco de dados simples em arquivo (db.json) ----------
const DB_FILE = path.join(__dirname, 'db.json');

function loadDB() {
  if (!fs.existsSync(DB_FILE)) {
    return { users: {}, payments: {} };
  }
  return JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
}

function saveDB(db) {
  fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2));
}

function getUser(db, userId) {
  if (!db.users[userId]) {
    db.users[userId] = { balance: 0, positions: {}, history: [] };
  }
  return db.users[userId];
}

// ---------- SSE: Atualização em tempo real sem dar F5 ----------
const sseClients = new Map();

function notifyUser(userId, event, data) {
  const clients = sseClients.get(userId);
  if (!clients) return;
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of clients) {
    res.write(payload);
  }
}

app.get('/api/stream/:userId', (req, res) => {
  const { userId } = req.params;
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  if (!sseClients.has(userId)) sseClients.set(userId, new Set());
  sseClients.get(userId).add(res);

  const db = loadDB();
  const user = getUser(db, userId);
  res.write(`event: balance\ndata: ${JSON.stringify(user)}\n\n`);

  req.on('close', () => {
    sseClients.get(userId)?.delete(res);
  });
});

// ---------- Conta do usuário ----------
app.get('/api/account/:userId', (req, res) => {
  const db = loadDB();
  const user = getUser(db, req.params.userId);
  saveDB(db);
  res.json(user);
});

// ---------- Cotações reais (brapi.dev) ----------
app.get('/api/quotes/:tickers', async (req, res) => {
  try {
    const symbols = req.params.tickers.split(',').join(',');
    const url = `https://brapi.dev/api/v2/stocks/quote?symbols=${symbols}`;
    const headers = BRAPI_KEY ? { Authorization: `Bearer ${BRAPI_KEY}` } : {};
    const r = await fetch(url, { headers });
    const data = await r.json();
    if (!r.ok) return res.status(r.status).json(data);

    const quotes = (data.results || []).map(x => ({
      symbol: x.symbol,
      name: x.data?.shortName || x.shortName || x.symbol,
      price: x.data?.regularMarketPrice ?? x.regularMarketPrice ?? null,
      change: x.data?.regularMarketChange ?? x.regularMarketChange ?? null,
      changePercent: x.data?.regularMarketChangePercent ?? x.regularMarketChangePercent ?? null,
      volume: x.data?.regularMarketVolume ?? x.regularMarketVolume ?? null,
      time: x.data?.regularMarketTime ?? x.regularMarketTime ?? null,
    }));
    res.json({ quotes });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ---------- Compra e Venda no servidor ----------
app.post('/api/trade', (req, res) => {
  const { userId, symbol, side, qty, price } = req.body;
  const nQty = Number(qty);
  const nPrice = Number(price);

  if (!userId || !symbol || !['BUY', 'SELL'].includes(side) || !nQty || nQty <= 0 || !nPrice || nPrice <= 0) {
    return res.status(400).json({ error: 'Dados da ordem inválidos' });
  }

  const db = loadDB();
  const user = getUser(db, userId);
  const total = nQty * nPrice;

  if (side === 'BUY') {
    if (total > user.balance) {
      return res.status(400).json({ error: 'Saldo insuficiente' });
    }
    user.balance -= total;
    const pos = user.positions[symbol] || { qty: 0, avgPrice: 0 };
    const newQty = pos.qty + nQty;
    pos.avgPrice = ((pos.qty * pos.avgPrice) + total) / newQty;
    pos.qty = newQty;
    user.positions[symbol] = pos;
  } else {
    const pos = user.positions[symbol];
    if (!pos || pos.qty < nQty) {
      return res.status(400).json({ error: 'Quantidade insuficiente para venda' });
    }
    user.balance += total;
    pos.qty -= nQty;
    if (pos.qty === 0) delete user.positions[symbol];
  }

  user.history.unshift({
    id: Date.now(),
    date: new Date().toLocaleString('pt-BR'),
    side,
    symbol,
    qty: nQty,
    price: nPrice,
    total,
  });
  user.history = user.history.slice(0, 50);

  saveDB(db);
  notifyUser(userId, 'balance', user);
  res.json(user);
});

// ---------- Asaas Helpers ----------
async function asaasCreateCustomer({ name, cpfCnpj, email }) {
  const r = await fetch(`${ASAAS_BASE}/customers`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', access_token: ASAAS_KEY },
    body: JSON.stringify({ name, cpfCnpj, email }),
  });
  const data = await r.json();
  if (!r.ok) throw new Error(data.errors?.[0]?.description || 'Erro ao criar cliente no Asaas');
  return data;
}

async function asaasCreatePixPayment({ customerId, value, description, externalReference }) {
  const dueDate = new Date(Date.now() + 24 * 3600 * 1000).toISOString().slice(0, 10);
  const r = await fetch(`${ASAAS_BASE}/payments`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', access_token: ASAAS_KEY },
    body: JSON.stringify({
      customer: customerId,
      billingType: 'PIX',
      value,
      dueDate,
      description,
      externalReference,
    }),
  });
  const data = await r.json();
  if (!r.ok) throw new Error(data.errors?.[0]?.description || 'Erro ao gerar Pix no Asaas');

  const qr = await fetch(`${ASAAS_BASE}/payments/${data.id}/pixQrCode`, {
    headers: { access_token: ASAAS_KEY },
  });
  const qrData = await qr.json();
  return { payment: data, pix: qrData };
}

// ---------- Criar depósito Pix ----------
app.post('/api/deposit', async (req, res) => {
  const { userId, amount, name, cpfCnpj, email } = req.body;
  const nAmount = Number(amount);
  if (!userId || !nAmount || nAmount < 5) {
    return res.status(400).json({ error: 'Valor mínimo R$ 5,00' });
  }

  // Modo simulado enquanto não configurar ASAAS_API_KEY
  if (!ASAAS_KEY) {
    const db = loadDB();
    const user = getUser(db, userId);
    user.balance += nAmount;
    saveDB(db);
    notifyUser(userId, 'payment_confirmed', {
      amount: nAmount,
      balance: user.balance,
      user,
    });
    return res.json({
      mode: 'simulated',
      message: 'Asaas não configurado. Recarga simulada aprovada.',
      amount: nAmount,
      balance: user.balance,
    });
  }

  try {
    const customer = await asaasCreateCustomer({ name, cpfCnpj, email });
    const { payment, pix } = await asaasCreatePixPayment({
      customerId: customer.id,
      value: nAmount,
      description: `Recarga usuário ${userId}`,
      externalReference: `deposit:${userId}:${Date.now()}`,
    });

    const db = loadDB();
    db.payments[payment.id] = { userId, amount: nAmount, status: 'PENDING' };
    saveDB(db);

    res.json({
      mode: 'asaas',
      paymentId: payment.id,
      invoiceUrl: payment.invoiceUrl,
      pixQrCode: pix.encodedImage,
      pixPayload: pix.payload,
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ---------- Webhook Asaas (confirma pagamento e atualiza a tela automaticamente) ----------
app.post('/api/webhook/asaas', (req, res) => {
  if (ASAAS_WEBHOOK_TOKEN && req.headers['asaas-access-token'] !== ASAAS_WEBHOOK_TOKEN) {
    return res.status(401).json({ error: 'Token inválido' });
  }

  const event = req.body?.event;
  const payment = req.body?.payment;

  if ((event === 'PAYMENT_RECEIVED' || event === 'PAYMENT_CONFIRMED') && payment?.id) {
    const db = loadDB();
    const record = db.payments[payment.id];
    if (record && record.status !== 'PAID') {
      record.status = 'PAID';
      const user = getUser(db, record.userId);
      user.balance += Number(payment.value);
      saveDB(db);

      notifyUser(record.userId, 'payment_confirmed', {
        paymentId: payment.id,
        amount: Number(payment.value),
        balance: user.balance,
        user,
      });
      console.log(`[Asaas] Pagamento confirmado: +R$ ${payment.value} para ${record.userId}`);
    }
  }

  res.json({ received: true });
});

app.listen(PORT, () => console.log(`Servidor rodando em http://localhost:${PORT}`));
