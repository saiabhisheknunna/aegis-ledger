'use strict';

/**
 * AegisLedger Cluster Supervisor & Control Plane
 * ----------------------------------------------
 * Spawns 3 genuinely independent OS processes (ledger-node.js) on ports
 * 4001, 4002, and 4003, and serves the interactive live demo dashboard
 * plus fault-injection and cluster-wide reconciliation APIs on port 4000.
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');
const { readJsonBody, sendJson, fetchJson, sleep } = require('./shared');

const CONTROL_PORT = Number(process.env.CONTROL_PORT || 4000);
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, '..', 'data');
const PUBLIC_DIR = path.join(__dirname, '..', 'public');
const RESULTS_DIR = path.join(__dirname, '..', 'results');
const NODE_SCRIPT = path.join(__dirname, 'ledger-node.js');

fs.mkdirSync(DATA_DIR, { recursive: true });
fs.mkdirSync(RESULTS_DIR, { recursive: true });

const NODE_DEFS = [
  { id: 'node-customer', role: 'Customer Wallet Gateway', port: 4001 },
  { id: 'node-merchant', role: 'Merchant Acquirer', port: 4002 },
  { id: 'node-processor', role: 'Payment Processor / Clearing', port: 4003 },
];

const processes = new Map(); // nodeId -> ChildProcess
const lastExitInfo = new Map(); // nodeId -> { code, signal, exitedAt }
const eventFeed = []; // recent cluster-level controller events

function logClusterEvent(type, message, meta = {}) {
  const entry = {
    ts: new Date().toISOString(),
    type,
    message,
    meta,
  };
  eventFeed.unshift(entry);
  if (eventFeed.length > 80) eventFeed.length = 80;
  return entry;
}

function getPeerString(selfId) {
  return NODE_DEFS.filter((n) => n.id !== selfId)
    .map((n) => `${n.id}=http://127.0.0.1:${n.port}`)
    .join(',');
}

function startNode(nodeId) {
  const def = NODE_DEFS.find((n) => n.id === nodeId);
  if (!def) throw new Error(`Unknown node: ${nodeId}`);
  const existing = processes.get(nodeId);
  if (existing && !existing.killed && existing.exitCode === null) {
    return { alreadyRunning: true, pid: existing.pid };
  }

  const child = spawn(process.execPath, [NODE_SCRIPT], {
    env: {
      ...process.env,
      NODE_ID: def.id,
      NODE_ROLE: def.role,
      PORT: String(def.port),
      PEERS: getPeerString(def.id),
      DATA_DIR,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  child.stdout.on('data', (d) => process.stdout.write(d));
  child.stderr.on('data', (d) => process.stderr.write(d));
  child.on('exit', (code, signal) => {
    lastExitInfo.set(nodeId, { code, signal, exitedAt: new Date().toISOString() });
    if (processes.get(nodeId) === child) {
      processes.delete(nodeId);
    }
  });

  processes.set(nodeId, child);
  logClusterEvent('NODE_STARTED', `Spawned independent process ${nodeId} (PID ${child.pid}) on :${def.port}`);
  return { started: true, pid: child.pid, port: def.port };
}

async function waitForNodeReady(nodeId, timeoutMs = 4000) {
  const def = NODE_DEFS.find((n) => n.id === nodeId);
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await fetchJson(`http://127.0.0.1:${def.port}/health`, { method: 'GET' }, 400);
      if (r.ok) return true;
    } catch {
      // retry
    }
    await sleep(100);
  }
  return false;
}

function crashNode(nodeId) {
  const child = processes.get(nodeId);
  if (!child) return { wasRunning: false };
  const pid = child.pid;
  child.kill('SIGTERM');
  processes.delete(nodeId);
  logClusterEvent('NODE_CRASHED', `Simulated hard crash: terminated ${nodeId} (PID ${pid})`);
  return { crashed: true, pid };
}

async function fetchClusterSnapshot() {
  const nodes = await Promise.all(
    NODE_DEFS.map(async (def) => {
      try {
        const res = await fetchJson(`http://127.0.0.1:${def.port}/state`, { method: 'GET' }, 900);
        if (res.ok && res.data) {
          return { ...def, alive: true, ...res.data };
        }
      } catch {
        // node offline/crashed
      }
      return {
        ...def,
        alive: false,
        status: 'DOWN',
        lastExit: lastExitInfo.get(def.id) || null,
        balances: {},
        transactions: [],
        unresolved: [],
        auditLog: [],
      };
    })
  );

  // Compute cross-node convergence & drift metrics
  const aliveNodes = nodes.filter((n) => n.alive);
  const uniqueDigests = [...new Set(aliveNodes.map((n) => n.digest))];
  const balanceDriftAccounts = [];
  if (aliveNodes.length >= 2) {
    const accountIds = Object.keys(aliveNodes[0].balances || {});
    for (const accId of accountIds) {
      const vals = aliveNodes.map((n) => (n.balances[accId] ? n.balances[accId].balance : null));
      if (new Set(vals).size > 1) {
        balanceDriftAccounts.push({
          accountId: accId,
          values: Object.fromEntries(aliveNodes.map((n) => [n.id, n.balances[accId]?.balance])),
        });
      }
    }
  }

  const allUnresolvedMap = new Map();
  for (const n of aliveNodes) {
    for (const u of n.unresolved || []) {
      const key = `${u.txId}:${u.type}`;
      if (!allUnresolvedMap.has(key)) {
        allUnresolvedMap.set(key, { ...u, seenOn: [n.id] });
      } else {
        allUnresolvedMap.get(key).seenOn.push(n.id);
      }
    }
  }

  // Compute system-wide conservation of money check (sum of all balances must stay constant!)
  const INITIAL_TOTAL = 36000; // 10000+8500+6000+5000+2500+4000
  const conservationChecks = aliveNodes.map((n) => {
    const sum = Object.values(n.balances || {}).reduce((s, a) => s + Number(a.balance || 0), 0);
    return { nodeId: n.id, totalBalance: Number(sum.toFixed(2)), expected: INITIAL_TOTAL, conserved: Math.abs(sum - INITIAL_TOTAL) < 0.01 };
  });

  return {
    timestamp: new Date().toISOString(),
    clusterHealth: {
      aliveCount: aliveNodes.length,
      totalCount: nodes.length,
      converged: aliveNodes.length === nodes.length && uniqueDigests.length === 1 && balanceDriftAccounts.length === 0,
      uniqueDigests: uniqueDigests.length,
      balanceDriftAccounts,
      conservationChecks,
      totalUnresolved: allUnresolvedMap.size,
    },
    nodes,
    unresolvedQueue: [...allUnresolvedMap.values()],
    eventFeed: eventFeed.slice(0, 35),
  };
}

async function runClusterReconcile() {
  const startedAt = Date.now();
  const reports = [];
  // Two anti-entropy passes guarantee transitive convergence across all 3 nodes
  for (let pass = 1; pass <= 2; pass++) {
    for (const def of NODE_DEFS) {
      try {
        const res = await fetchJson(`http://127.0.0.1:${def.port}/reconcile`, { method: 'POST', body: '{}' }, 3000);
        reports.push({ pass, nodeId: def.id, ok: res.ok, report: res.data });
      } catch (err) {
        reports.push({ pass, nodeId: def.id, ok: false, error: err.message });
      }
    }
  }
  const durationMs = Date.now() - startedAt;
  const snapshot = await fetchClusterSnapshot();
  logClusterEvent(
    'RECONCILE_COMPLETE',
    `Reconciliation finished in ${durationMs}ms — converged=${snapshot.clusterHealth.converged}, unresolved=${snapshot.clusterHealth.totalUnresolved}`
  );
  return { durationMs, reports, clusterHealth: snapshot.clusterHealth };
}

function getContentType(filePath) {
  if (filePath.endsWith('.html')) return 'text/html; charset=utf-8';
  if (filePath.endsWith('.css')) return 'text/css; charset=utf-8';
  if (filePath.endsWith('.js')) return 'application/javascript; charset=utf-8';
  if (filePath.endsWith('.json')) return 'application/json; charset=utf-8';
  if (filePath.endsWith('.svg')) return 'image/svg+xml';
  return 'text/plain; charset=utf-8';
}

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
    });
    return res.end();
  }

  const parsedUrl = new URL(req.url, `http://127.0.0.1:${CONTROL_PORT}`);
  const pathname = parsedUrl.pathname;

  try {
    // Cluster state snapshot
    if (req.method === 'GET' && pathname === '/api/cluster') {
      const snap = await fetchClusterSnapshot();
      return sendJson(res, 200, snap);
    }

    // Read latest benchmark results if available
    if (req.method === 'GET' && pathname === '/api/benchmark') {
      const file = path.join(RESULTS_DIR, 'evaluation-results.json');
      if (!fs.existsSync(file)) {
        return sendJson(res, 200, { available: false });
      }
      return sendJson(res, 200, { available: true, results: JSON.parse(fs.readFileSync(file, 'utf8')) });
    }

    // Submit payment via selected gateway node
    if (req.method === 'POST' && pathname === '/api/tx') {
      const body = await readJsonBody(req);
      const targetId = body.nodeId || 'node-customer';
      const def = NODE_DEFS.find((n) => n.id === targetId) || NODE_DEFS[0];
      const result = await fetchJson(`http://127.0.0.1:${def.port}/tx`, {
        method: 'POST',
        body: JSON.stringify(body),
      }, 4500);
      logClusterEvent(
        result.data?.duplicatePrevented
          ? 'DUPLICATE_BLOCKED'
          : result.data?.conflictDetected
          ? 'CONFLICT_FLAGGED'
          : result.ok
          ? 'TX_PROCESSED'
          : 'TX_REJECTED',
        `${body.from} → ${body.to} ₹${body.amount} via ${def.id}: ${
          result.data?.duplicatePrevented
            ? 'DUPLICATE PREVENTED'
            : result.data?.conflictDetected
            ? 'CONFLICT QUARANTINED'
            : result.data?.tx?.state || result.data?.error || result.status
        }`
      );
      return sendJson(res, result.status, result.data);
    }

    // Concurrent burst across multiple merchants
    if (req.method === 'POST' && pathname === '/api/demo/concurrent') {
      const batchId = Date.now().toString(36);
      const requests = [
        { nodeId: 'node-customer', from: 'cust-alice', to: 'merch-metro', amount: 1200, idempotencyKey: `burst-${batchId}-1` },
        { nodeId: 'node-merchant', from: 'cust-alice', to: 'merch-cafe', amount: 800, idempotencyKey: `burst-${batchId}-2` },
        { nodeId: 'node-processor', from: 'cust-alice', to: 'merch-tech', amount: 1500, idempotencyKey: `burst-${batchId}-3` },
        { nodeId: 'node-customer', from: 'cust-bob', to: 'merch-metro', amount: 950, idempotencyKey: `burst-${batchId}-4` },
        { nodeId: 'node-merchant', from: 'cust-carol', to: 'merch-cafe', amount: 600, idempotencyKey: `burst-${batchId}-5` },
      ];
      const startedAt = Date.now();
      const results = await Promise.all(
        requests.map((r) => {
          const def = NODE_DEFS.find((n) => n.id === r.nodeId);
          return fetchJson(`http://127.0.0.1:${def.port}/tx`, {
            method: 'POST',
            body: JSON.stringify(r),
          }, 5000).catch((e) => ({ ok: false, status: 503, data: { error: e.message } }));
        })
      );
      const elapsedMs = Date.now() - startedAt;
      logClusterEvent('CONCURRENT_BURST', `Processed ${requests.length} simultaneous cross-node payments in ${elapsedMs}ms`);
      return sendJson(res, 200, { elapsedMs, results });
    }

    // Toggle node faults (partition, delay)
    if (req.method === 'POST' && pathname === '/api/node/faults') {
      const body = await readJsonBody(req);
      const def = NODE_DEFS.find((n) => n.id === body.nodeId);
      if (!def) return sendJson(res, 404, { error: 'Node not found' });
      const resFault = await fetchJson(`http://127.0.0.1:${def.port}/faults`, {
        method: 'POST',
        body: JSON.stringify(body),
      }, 2000);
      logClusterEvent('FAULT_TOGGLED', `${def.id} faults updated: ${JSON.stringify(resFault.data.faults)}`);
      return sendJson(res, resFault.status, resFault.data);
    }

    // Crash / kill a node process
    if (req.method === 'POST' && pathname === '/api/node/crash') {
      const body = await readJsonBody(req);
      const result = crashNode(body.nodeId);
      return sendJson(res, 200, result);
    }

    // Restart a crashed node process (replays WAL!)
    if (req.method === 'POST' && pathname === '/api/node/restart') {
      const body = await readJsonBody(req);
      const info = startNode(body.nodeId);
      const ready = await waitForNodeReady(body.nodeId, 4000);
      logClusterEvent('NODE_RECOVERED', `${body.nodeId} restarted and replayed WAL (ready=${ready})`);
      return sendJson(res, 200, { ...info, ready });
    }

    // Cluster-wide reconciliation
    if (req.method === 'POST' && pathname === '/api/reconcile') {
      const report = await runClusterReconcile();
      return sendJson(res, 200, report);
    }

    // Resolve an unresolved queue item
    if (req.method === 'POST' && pathname === '/api/unresolved/resolve') {
      const body = await readJsonBody(req);
      const def = NODE_DEFS.find((n) => n.alive !== false) || NODE_DEFS[0];
      const result = await fetchJson(`http://127.0.0.1:${def.port}/unresolved/resolve`, {
        method: 'POST',
        body: JSON.stringify(body),
      }, 3000);
      logClusterEvent('OPERATOR_RESOLVED', `Operator resolved ${body.txId} with action=${String(body.action).toUpperCase()}`);
      return sendJson(res, result.status, result.data);
    }

    // Simulate WAL tampering on a node (auditability demo)
    if (req.method === 'POST' && pathname === '/api/node/tamper-wal') {
      const body = await readJsonBody(req);
      const def = NODE_DEFS.find((n) => n.id === (body.nodeId || 'node-customer'));
      if (!def) return sendJson(res, 404, { error: 'Node not found' });
      const resTamper = await fetchJson(`http://127.0.0.1:${def.port}/demo/tamper-wal`, { method: 'POST', body: '{}' }, 2000);
      logClusterEvent('WAL_TAMPER_SIMULATED', `Injected unauthorized byte edit into ${def.id} WAL — integrity check: ${resTamper.data?.walIntegrity?.ok ? 'OK' : 'TAMPER DETECTED!'}`);
      return sendJson(res, resTamper.status, resTamper.data);
    }

    // Restore original WAL backup after tamper demo
    if (req.method === 'POST' && pathname === '/api/node/restore-wal') {
      const body = await readJsonBody(req);
      const def = NODE_DEFS.find((n) => n.id === (body.nodeId || 'node-customer'));
      if (!def) return sendJson(res, 404, { error: 'Node not found' });
      const resRestore = await fetchJson(`http://127.0.0.1:${def.port}/demo/restore-wal`, { method: 'POST', body: '{}' }, 2000);
      logClusterEvent('WAL_RESTORED', `Restored clean WAL backup on ${def.id} — integrity check: ${resRestore.data?.walIntegrity?.ok ? 'VERIFIED' : 'FAILED'}`);
      return sendJson(res, resRestore.status, resRestore.data);
    }

    // Reset entire cluster (ensures all 3 nodes are alive first)
    if (req.method === 'POST' && pathname === '/api/reset') {
      for (const def of NODE_DEFS) {
        if (!processes.has(def.id)) {
          startNode(def.id);
          await waitForNodeReady(def.id, 4000);
        }
        await fetchJson(`http://127.0.0.1:${def.port}/reset`, { method: 'POST', body: '{}' }, 2000).catch(() => {});
      }
      eventFeed.length = 0;
      logClusterEvent('CLUSTER_RESET', 'All 3 nodes reset cleanly to genesis balances (₹36,000 total).');
      return sendJson(res, 200, { ok: true });
    }

    // Static dashboard files
    if (req.method === 'GET') {
      const safePath = pathname === '/' ? '/index.html' : pathname;
      const fullPath = path.normalize(path.join(PUBLIC_DIR, safePath));
      if (!fullPath.startsWith(PUBLIC_DIR) || !fs.existsSync(fullPath)) {
        return sendJson(res, 404, { error: 'Not found' });
      }
      const data = fs.readFileSync(fullPath);
      res.writeHead(200, { 'Content-Type': getContentType(fullPath) });
      return res.end(data);
    }

    return sendJson(res, 404, { error: 'Not found' });
  } catch (err) {
    return sendJson(res, 500, { error: err.message });
  }
});

async function boot() {
  for (const def of NODE_DEFS) {
    startNode(def.id);
  }
  await Promise.all(NODE_DEFS.map((d) => waitForNodeReady(d.id, 5000)));
  server.listen(CONTROL_PORT, '127.0.0.1', () => {
    console.log('===============================================================');
    console.log('  AegisLedger Cluster Supervisor RUNNING');
    console.log(`  Live Dashboard : http://127.0.0.1:${CONTROL_PORT}`);
    console.log('  Node 1 (Issuer): http://127.0.0.1:4001  (node-customer)');
    console.log('  Node 2 (Acq.)  : http://127.0.0.1:4002  (node-merchant)');
    console.log('  Node 3 (Clear) : http://127.0.0.1:4003  (node-processor)');
    console.log('===============================================================');
  });
}

function shutdown() {
  for (const [, child] of processes.entries()) {
    try {
      child.kill('SIGTERM');
    } catch {
      // ignore
    }
  }
  process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

boot();
