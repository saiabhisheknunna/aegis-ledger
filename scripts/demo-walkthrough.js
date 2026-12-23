'use strict';

/**
 * Headless CLI walkthrough of the PS-02 Required Demonstration.
 * Assumes `node src/cluster.js` is running on http://127.0.0.1:4000.
 */

const { fetchJson, sleep } = require('../src/shared');
const BASE = 'http://127.0.0.1:4000';

async function main() {
  console.log('=== AegisLedger PS-02 Required Demo Walkthrough ===\n');

  console.log('1) Resetting cluster to clean genesis state (₹36,000 conserved)...');
  await fetchJson(`${BASE}/api/reset`, { method: 'POST', body: '{}' });

  console.log('2) Running 5 concurrent payments across 3 independent nodes...');
  const burst = await fetchJson(`${BASE}/api/demo/concurrent`, { method: 'POST', body: '{}' });
  console.log(`   Done in ${burst.data.elapsedMs}ms`);

  console.log('3) Replaying the exact same payment request (idempotency check)...');
  const firstTx = burst.data.results[0].data.tx;
  const replay = await fetchJson(`${BASE}/api/tx`, {
    method: 'POST',
    body: JSON.stringify({
      nodeId: 'node-customer',
      from: firstTx.from,
      to: firstTx.to,
      amount: firstTx.amount,
      idempotencyKey: firstTx.idempotencyKey,
    }),
  });
  console.log(`   duplicatePrevented = ${replay.data.duplicatePrevented}`);

  console.log('4) Partitioning node-processor & delaying node-merchant confirmation by 400ms...');
  await fetchJson(`${BASE}/api/node/faults`, { method: 'POST', body: JSON.stringify({ nodeId: 'node-processor', partitioned: true }) });
  await fetchJson(`${BASE}/api/node/faults`, { method: 'POST', body: JSON.stringify({ nodeId: 'node-merchant', delayConfirmMs: 400 }) });

  console.log('5) Processing payment while node-processor is partitioned (2/3 quorum holds)...');
  const partTx = await fetchJson(`${BASE}/api/tx`, {
    method: 'POST',
    body: JSON.stringify({
      nodeId: 'node-customer',
      from: 'cust-alice',
      to: 'merch-tech',
      amount: 300,
      idempotencyKey: 'demo-partition-tx',
    }),
  });
  console.log(`   state = ${partTx.data.tx?.state}, acks = ${partTx.data.acks?.join(', ')}`);

  console.log('6) Hard-crashing node-merchant (SIGTERM)...');
  await fetchJson(`${BASE}/api/node/crash`, { method: 'POST', body: JSON.stringify({ nodeId: 'node-merchant' }) });
  await sleep(300);

  console.log('7) Reconnecting node-processor & restarting node-merchant (replays WAL)...');
  await fetchJson(`${BASE}/api/node/faults`, { method: 'POST', body: JSON.stringify({ nodeId: 'node-processor', partitioned: false }) });
  await fetchJson(`${BASE}/api/node/restart`, { method: 'POST', body: JSON.stringify({ nodeId: 'node-merchant' }) });

  console.log('8) Submitting an orphan PENDING payment (unconfirmed hold)...');
  const orphan = await fetchJson(`${BASE}/api/tx`, {
    method: 'POST',
    body: JSON.stringify({
      nodeId: 'node-customer',
      from: 'cust-bob',
      to: 'merch-metro',
      amount: 400,
      idempotencyKey: 'demo-orphan-tx',
      forceHoldOnly: true,
    }),
  });
  console.log(`   orphan tx = ${orphan.data.tx?.txId} (${orphan.data.tx?.state})`);

  console.log('9) Waiting 5.2s so orphan exceeds PENDING TTL, then running Reconciliation...');
  await sleep(5200);
  const recon = await fetchJson(`${BASE}/api/reconcile`, { method: 'POST', body: '{}' });
  console.log(`   Reconciliation duration : ${recon.data.durationMs}ms`);
  console.log(`   Converged               : ${recon.data.clusterHealth.converged}`);
  console.log(`   Balance drift accounts  : ${recon.data.clusterHealth.balanceDriftAccounts.length}`);
  console.log(`   Explicit unresolved     : ${recon.data.clusterHealth.totalUnresolved}`);

  console.log('\nDemo complete! Open http://127.0.0.1:4000 to inspect or resolve the unresolved queue item.');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
