'use strict';

const crypto = require('crypto');

const TX_STATES = Object.freeze({
  INITIATED: 'INITIATED',
  PENDING: 'PENDING',
  CONFIRMED: 'CONFIRMED',
  FAILED: 'FAILED',
  REVERSED: 'REVERSED',
  UNRESOLVED_REVIEW: 'UNRESOLVED_REVIEW',
});

// Terminal states cannot regress to non-terminal states
const STATE_RANK = Object.freeze({
  INITIATED: 1,
  PENDING: 2,
  CONFIRMED: 4,
  FAILED: 4,
  REVERSED: 5,
  UNRESOLVED_REVIEW: 3,
});

const INITIAL_ACCOUNTS = Object.freeze({
  'cust-alice': { id: 'cust-alice', name: 'Alice Rao', type: 'customer', balance: 10000 },
  'cust-bob': { id: 'cust-bob', name: 'Bob Nair', type: 'customer', balance: 8500 },
  'cust-carol': { id: 'cust-carol', name: 'Carol Iyer', type: 'customer', balance: 6000 },
  'merch-metro': { id: 'merch-metro', name: 'MetroMart Retail', type: 'merchant', balance: 5000 },
  'merch-cafe': { id: 'merch-cafe', name: 'SpiceCafe Express', type: 'merchant', balance: 2500 },
  'merch-tech': { id: 'merch-tech', name: 'VoltTech Store', type: 'merchant', balance: 4000 },
});

function sha256(input) {
  return crypto.createHash('sha256').update(String(input)).digest('hex');
}

function canonicalPayloadHash(tx) {
  return sha256(
    JSON.stringify({
      from: tx.from,
      to: tx.to,
      amount: Number(tx.amount),
      currency: tx.currency || 'INR',
      idempotencyKey: tx.idempotencyKey,
    })
  );
}

function cloneInitialAccounts() {
  const out = {};
  for (const [k, v] of Object.entries(INITIAL_ACCOUNTS)) {
    out[k] = {
      id: v.id,
      name: v.name,
      type: v.type,
      balance: v.balance,
      held: 0,
    };
  }
  return out;
}

function isTerminal(state) {
  return state === TX_STATES.CONFIRMED || state === TX_STATES.FAILED || state === TX_STATES.REVERSED;
}

function formatINR(amount) {
  return `₹${Number(amount).toLocaleString('en-IN', { minimumFractionDigits: 0, maximumFractionDigits: 2 })}`;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > 2 * 1024 * 1024) {
        reject(new Error('Payload too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (err) {
        reject(new Error('Invalid JSON body'));
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

async function fetchJson(url, options = {}, timeoutMs = 1500) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const resp = await fetch(url, {
      ...options,
      headers: {
        'Content-Type': 'application/json',
        ...(options.headers || {}),
      },
      signal: controller.signal,
    });
    const text = await resp.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : {};
    } catch {
      json = { raw: text };
    }
    return { ok: resp.ok, status: resp.status, data: json };
  } finally {
    clearTimeout(timer);
  }
}

module.exports = {
  TX_STATES,
  STATE_RANK,
  INITIAL_ACCOUNTS,
  sha256,
  canonicalPayloadHash,
  cloneInitialAccounts,
  isTerminal,
  formatINR,
  sleep,
  readJsonBody,
  sendJson,
  fetchJson,
};
