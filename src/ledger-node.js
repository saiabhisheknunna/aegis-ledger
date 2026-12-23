'use strict';

/**
 * AegisLedger Independent Distributed Payment Node
 * ------------------------------------------------
 * Runs as an isolated OS process with its own:
 *  - Durable append-only SHA-256 hash-chained WAL on disk
 *  - Materialized account balances + reservation/hold accounting
 *  - Idempotency key registry with payload-hash conflict detection
 *  - Per-account async FIFO mutex preventing concurrent double-spends
 *  - Strict transaction FSM (INITIATED -> PENDING -> CONFIRMED/FAILED/REVERSED/UNRESOLVED_REVIEW)
 *  - Fault injection hooks (network partition, confirmation delay)
 *  - Anti-entropy reconciliation engine comparing peer digests & logs
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const {
  TX_STATES,
  STATE_RANK,
  sha256,
  canonicalPayloadHash,
  cloneInitialAccounts,
  isTerminal,
  sleep,
  readJsonBody,
  sendJson,
  fetchJson,
} = require('./shared');

// ---- Configuration from CLI / ENV ----
const NODE_ID = process.env.NODE_ID || 'node-customer';
const NODE_ROLE = process.env.NODE_ROLE || 'Customer Wallet Gateway';
const PORT = Number(process.env.PORT || 4001);
const PEERS = (process.env.PEERS || '')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean)
  .map((entry) => {
    const [id, url] = entry.split('=');
    return { id, url };
  });
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, '..', 'data');
fs.mkdirSync(DATA_DIR, { recursive: true });
const WAL_PATH = path.join(DATA_DIR, `${NODE_ID}.wal.jsonl`);

// ---- Durable State ----
let lamportClock = 0;
let lastWalHash = 'GENESIS';
let walSeq = 0;
let accounts = cloneInitialAccounts();
const transactions = new Map(); // txId -> txRecord
const idempotencyIndex = new Map(); // idempotencyKey -> { txId, payloadHash }
const auditLog = []; // in-memory mirror of WAL events (bounded view returned by API)
const unresolvedQueue = new Map(); // txId -> unresolved entry

// ---- Runtime Fault Controls ----
const faults = {
  partitioned: false, // drops inbound/outbound peer replication
  delayConfirmMs: 0, // delays confirmation ACKs to simulate slow network
  dropNextAck: false, // drops one outgoing replication message
};

// ---- Per-Account FIFO Async Mutex ----
const accountLocks = new Map();
function withAccountLocks(accountIds, fn) {
  const uniqueSorted = [...new Set(accountIds)].sort();
  return uniqueSorted.reduceRight(
    (next, id) => () => {
      const prev = accountLocks.get(id) || Promise.resolve();
      let release;
      const current = new Promise((r) => (release = r));
      accountLocks.set(id, prev.then(() => current));
      return prev.then(async () => {
        try {
          return await next();
        } finally {
          release();
        }
      });
    },
    fn
  )();
}

function tickClock(remoteClock = 0) {
  lamportClock = Math.max(lamportClock, Number(remoteClock || 0)) + 1;
  return lamportClock;
}

// ---- Append-Only Hash-Chained WAL ----
function appendWal(eventType, payload, skipDisk = false) {
  walSeq += 1;
  const entry = {
    seq: walSeq,
    nodeId: NODE_ID,
    clock: tickClock(payload.clock || 0),
    ts: new Date().toISOString(),
    eventType,
    payload,
    prevHash: lastWalHash,
  };
  entry.entryHash = sha256(JSON.stringify(entry));
  lastWalHash = entry.entryHash;
  auditLog.push(entry);
  if (!skipDisk) {
    fs.appendFileSync(WAL_PATH, JSON.stringify(entry) + '\n', { encoding: 'utf8' });
  }
  return entry;
}

function applyEvent(eventType, payload) {
  switch (eventType) {
    case 'TX_INITIATED': {
      const tx = payload.tx;
      transactions.set(tx.txId, { ...tx, history: [...(tx.history || [])] });
      if (tx.idempotencyKey && !idempotencyIndex.has(tx.idempotencyKey)) {
        idempotencyIndex.set(tx.idempotencyKey, {
          txId: tx.txId,
          payloadHash: tx.payloadHash,
        });
      }
      break;
    }
    case 'TX_HOLD_PLACED': {
      const tx = transactions.get(payload.txId);
      const fromAcc = accounts[payload.from];
      if (tx && fromAcc && !tx.holdApplied) {
        fromAcc.held = Number((fromAcc.held + tx.amount).toFixed(2));
        tx.holdApplied = true;
        tx.state = TX_STATES.PENDING;
        tx.updatedAt = payload.ts || new Date().toISOString();
      }
      break;
    }
    case 'TX_STATE_CHANGED': {
      const tx = transactions.get(payload.txId);
      if (!tx) break;
      const fromAcc = accounts[tx.from];
      const toAcc = accounts[tx.to];
      const prevState = tx.state;
      const nextState = payload.nextState;

      // Apply balance settlement EXACTLY ONCE when entering CONFIRMED
      if (nextState === TX_STATES.CONFIRMED && !tx.settled) {
        if (fromAcc) {
          if (tx.holdApplied) {
            fromAcc.held = Math.max(0, Number((fromAcc.held - tx.amount).toFixed(2)));
          }
          fromAcc.balance = Number((fromAcc.balance - tx.amount).toFixed(2));
        }
        if (toAcc) {
          toAcc.balance = Number((toAcc.balance + tx.amount).toFixed(2));
        }
        tx.settled = true;
        tx.holdApplied = false;
        tx.confirmedAt = payload.ts || new Date().toISOString();
      }

      // Release hold on FAILED
      if (nextState === TX_STATES.FAILED && tx.holdApplied && !tx.settled) {
        if (fromAcc) {
          fromAcc.held = Math.max(0, Number((fromAcc.held - tx.amount).toFixed(2)));
        }
        tx.holdApplied = false;
      }

      // Reverse settlement EXACTLY ONCE on REVERSED
      if (nextState === TX_STATES.REVERSED && !tx.reversed) {
        if (tx.settled) {
          if (fromAcc) fromAcc.balance = Number((fromAcc.balance + tx.amount).toFixed(2));
          if (toAcc) toAcc.balance = Number((toAcc.balance - tx.amount).toFixed(2));
        } else if (tx.holdApplied) {
          if (fromAcc) {
            fromAcc.held = Math.max(0, Number((fromAcc.held - tx.amount).toFixed(2)));
          }
          tx.holdApplied = false;
        }
        tx.reversed = true;
        tx.settled = false;
      }

      tx.state = nextState;
      tx.updatedAt = payload.ts || new Date().toISOString();
      if (payload.reason) tx.reason = payload.reason;
      if (payload.acks) {
        tx.acks = [...new Set([...(tx.acks || []), ...payload.acks])];
      }
      if (payload.resolution) {
        tx.resolution = payload.resolution;
      }
      tx.history.push({
        ts: tx.updatedAt,
        fromState: prevState,
        toState: nextState,
        nodeId: payload.actor || NODE_ID,
        reason: payload.reason || 'state transition',
      });

      if (nextState === TX_STATES.UNRESOLVED_REVIEW) {
        unresolvedQueue.set(tx.txId, {
          txId: tx.txId,
          idempotencyKey: tx.idempotencyKey,
          type: payload.conflictType || 'MANUAL_REVIEW',
          reason: payload.reason || 'Requires operator review',
          flaggedAt: tx.updatedAt,
          details: payload.details || null,
        });
      } else if (isTerminal(nextState)) {
        unresolvedQueue.delete(tx.txId);
      }
      break;
    }
    case 'TX_ACK_RECORDED': {
      const tx = transactions.get(payload.txId);
      if (tx && payload.peerId) {
        tx.acks = [...new Set([...(tx.acks || []), payload.peerId])];
      }
      break;
    }
    case 'CONFLICT_FLAGGED': {
      unresolvedQueue.set(payload.key, {
        txId: payload.txId || payload.key,
        idempotencyKey: payload.idempotencyKey || payload.key,
        type: payload.conflictType || 'PAYLOAD_CONFLICT',
        reason: payload.reason,
        flaggedAt: payload.ts || new Date().toISOString(),
        details: payload.details || null,
      });
      break;
    }
    case 'WAL_RESET': {
      accounts = cloneInitialAccounts();
      transactions.clear();
      idempotencyIndex.clear();
      unresolvedQueue.clear();
      break;
    }
    default:
      break;
  }
}

function recordEvent(eventType, payload) {
  const entry = appendWal(eventType, payload, false);
  applyEvent(eventType, { ...payload, ts: entry.ts });
  return entry;
}

function loadWalOnStartup() {
  if (!fs.existsSync(WAL_PATH)) return { replayed: 0, integrityOk: true };
  const raw = fs.readFileSync(WAL_PATH, 'utf8');
  const lines = raw.split(/\r?\n/).filter(Boolean);
  let expectedPrev = 'GENESIS';
  let integrityOk = true;
  let replayed = 0;

  for (const line of lines) {
    try {
      const entry = JSON.parse(line);
      const { entryHash, ...rest } = entry;
      const computed = sha256(JSON.stringify(rest));
      if (entry.prevHash !== expectedPrev || computed !== entryHash) {
        integrityOk = false;
      }
      expectedPrev = entryHash;
      lastWalHash = entryHash;
      walSeq = entry.seq;
      lamportClock = Math.max(lamportClock, entry.clock || 0);
      auditLog.push(entry);
      applyEvent(entry.eventType, { ...entry.payload, ts: entry.ts });
      replayed += 1;
    } catch {
      integrityOk = false;
    }
  }
  return { replayed, integrityOk };
}

const startupRecovery = loadWalOnStartup();

// ---- Helper: Digest & Integrity ----
function computeLedgerDigest() {
  const txList = [...transactions.values()]
    .map((t) => `${t.txId}:${t.state}:${t.payloadHash}:${t.amount}:${t.settled ? 1 : 0}:${t.reversed ? 1 : 0}`)
    .sort();
  return sha256(txList.join('|'));
}

function getBalancesSnapshot() {
  const out = {};
  for (const [id, acc] of Object.entries(accounts)) {
    out[id] = {
      id: acc.id,
      name: acc.name,
      type: acc.type,
      balance: acc.balance,
      held: acc.held,
      available: Number((acc.balance - acc.held).toFixed(2)),
    };
  }
  return out;
}

function verifyWalIntegrity() {
  if (!fs.existsSync(WAL_PATH)) return { ok: true, entries: 0, headHash: 'GENESIS' };
  const lines = fs.readFileSync(WAL_PATH, 'utf8').split(/\r?\n/).filter(Boolean);
  let expectedPrev = 'GENESIS';
  for (let i = 0; i < lines.length; i++) {
    const entry = JSON.parse(lines[i]);
    const { entryHash, ...rest } = entry;
    if (entry.prevHash !== expectedPrev || sha256(JSON.stringify(rest)) !== entryHash) {
      return { ok: false, entries: lines.length, corruptedAtSeq: entry.seq, headHash: expectedPrev };
    }
    expectedPrev = entryHash;
  }
  return { ok: true, entries: lines.length, headHash: expectedPrev };
}

// ---- Peer Replication Helper ----
async function replicateToPeer(peer, pathSuffix, body, timeoutMs = 1200) {
  if (faults.partitioned) {
    return { ok: false, peerId: peer.id, reason: 'LOCAL_PARTITIONED' };
  }
  if (faults.dropNextAck) {
    faults.dropNextAck = false;
    return { ok: false, peerId: peer.id, reason: 'DROPPED_MESSAGE_FAULT' };
  }
  try {
    const res = await fetchJson(
      `${peer.url}${pathSuffix}`,
      {
        method: 'POST',
        body: JSON.stringify({ ...body, senderNode: NODE_ID, clock: lamportClock }),
      },
      timeoutMs
    );
    return { ok: res.ok && res.data && res.data.accepted !== false, peerId: peer.id, data: res.data, status: res.status };
  } catch (err) {
    return { ok: false, peerId: peer.id, reason: err.name === 'AbortError' ? 'TIMEOUT' : err.message };
  }
}

// ---- Core Transaction Submission (Client-facing) ----
async function handleSubmitTransaction(body) {
  const from = body.from;
  const to = body.to;
  const amount = Number(body.amount);
  const idempotencyKey = body.idempotencyKey || `idem-${crypto.randomUUID()}`;
  const forceHoldOnly = Boolean(body.forceHoldOnly); // for demo: create orphan PENDING

  if (!accounts[from] || !accounts[to]) {
    return { status: 400, payload: { error: 'Invalid source or destination account' } };
  }
  if (from === to) {
    return { status: 400, payload: { error: 'Source and destination must differ' } };
  }
  if (!Number.isFinite(amount) || amount <= 0) {
    return { status: 400, payload: { error: 'Amount must be a positive number' } };
  }

  const incomingHash = canonicalPayloadHash({ from, to, amount, currency: 'INR', idempotencyKey });

  return withAccountLocks([from, to], async () => {
    // 1. Idempotency & Payload Conflict Check
    const existingRef = idempotencyIndex.get(idempotencyKey);
    if (existingRef) {
      const existingTx = transactions.get(existingRef.txId);
      if (existingRef.payloadHash === incomingHash) {
        recordEvent('DUPLICATE_BLOCKED', {
          txId: existingRef.txId,
          idempotencyKey,
          reason: 'Exact idempotency replay intercepted — zero extra debit/credit applied.',
        });
        return {
          status: 200,
          payload: {
            duplicatePrevented: true,
            message: 'Duplicate request intercepted via idempotency key; returning original transaction state.',
            tx: existingTx,
            balances: getBalancesSnapshot(),
          },
        };
      } else {
        // Same key, DIFFERENT payload -> quarantine without mutating balances!
        recordEvent('CONFLICT_FLAGGED', {
          key: `conflict:${idempotencyKey}`,
          txId: existingRef.txId,
          idempotencyKey,
          conflictType: 'PAYLOAD_CONFLICT',
          reason: `Idempotency key reused with conflicting payload (original ${existingTx.amount} INR to ${existingTx.to}, incoming ${amount} INR to ${to}).`,
          details: {
            original: { from: existingTx.from, to: existingTx.to, amount: existingTx.amount, hash: existingRef.payloadHash },
            incoming: { from, to, amount, hash: incomingHash },
          },
        });
        return {
          status: 409,
          payload: {
            conflictDetected: true,
            error: 'Idempotency key conflict: payload differs from original transaction. Flagged for review.',
            originalTx: existingTx,
          },
        };
      }
    }

    // 2. Create INITIATED record
    const txId = body.txId || `tx-${Date.now().toString(36)}-${crypto.randomBytes(3).toString('hex')}`;
    const now = new Date().toISOString();
    const tx = {
      txId,
      idempotencyKey,
      payloadHash: incomingHash,
      from,
      to,
      amount: Number(amount.toFixed(2)),
      currency: 'INR',
      originNode: NODE_ID,
      state: TX_STATES.INITIATED,
      settled: false,
      holdApplied: false,
      reversed: false,
      acks: [NODE_ID],
      createdAt: now,
      updatedAt: now,
      history: [{ ts: now, fromState: null, toState: TX_STATES.INITIATED, nodeId: NODE_ID, reason: 'Transaction accepted at gateway' }],
    };

    recordEvent('TX_INITIATED', { tx });

    // 3. Available Balance Check (atomic under per-account mutex)
    const available = Number((accounts[from].balance - accounts[from].held).toFixed(2));
    if (available < tx.amount) {
      recordEvent('TX_STATE_CHANGED', {
        txId,
        nextState: TX_STATES.FAILED,
        actor: NODE_ID,
        reason: `Insufficient available balance (available ₹${available}, required ₹${tx.amount}).`,
      });
      return {
        status: 422,
        payload: {
          error: 'Insufficient available balance',
          tx: transactions.get(txId),
          balances: getBalancesSnapshot(),
        },
      };
    }

    // 4. Reserve funds (HOLD) -> transition to PENDING
    recordEvent('TX_HOLD_PLACED', { txId, from, amount: tx.amount });
    recordEvent('TX_STATE_CHANGED', {
      txId,
      nextState: TX_STATES.PENDING,
      actor: NODE_ID,
      reason: `Reserved ₹${tx.amount} hold; awaiting quorum confirmation (never settled on local ACK alone).`,
      acks: [NODE_ID],
    });

    if (forceHoldOnly) {
      return {
        status: 202,
        payload: {
          quorumReached: false,
          message: 'Transaction held in PENDING (simulated missing confirmation).',
          tx: transactions.get(txId),
          balances: getBalancesSnapshot(),
        },
      };
    }

    // 5. Phase 1: Replicate PENDING to peers and collect ACKs
    const currentTx = transactions.get(txId);
    const ackResults = await Promise.all(
      PEERS.map((peer) => replicateToPeer(peer, '/internal/prepare', { tx: currentTx }))
    );

    const grantedAcks = [NODE_ID];
    for (const r of ackResults) {
      if (r.ok) {
        grantedAcks.push(r.peerId);
        recordEvent('TX_ACK_RECORDED', { txId, peerId: r.peerId });
      }
    }

    const totalNodes = PEERS.length + 1;
    const quorumNeeded = Math.floor(totalNodes / 2) + 1; // 2 of 3

    if (grantedAcks.length < quorumNeeded) {
      // Do NOT falsely claim final settlement! Stay PENDING or flag review.
      recordEvent('TX_STATE_CHANGED', {
        txId,
        nextState: TX_STATES.UNRESOLVED_REVIEW,
        actor: NODE_ID,
        conflictType: 'QUORUM_UNREACHABLE',
        reason: `Only ${grantedAcks.length}/${totalNodes} ACKs received (need ${quorumNeeded}). Funds remain safely held; not finalized locally.`,
        acks: grantedAcks,
      });
      return {
        status: 202,
        payload: {
          quorumReached: false,
          acks: grantedAcks,
          tx: transactions.get(txId),
          balances: getBalancesSnapshot(),
          message: 'Quorum not reached due to partition/delay. Marked UNRESOLVED_REVIEW; no false settlement.',
        },
      };
    }

    // 6. Phase 2: Quorum reached -> Commit CONFIRMED locally and broadcast
    recordEvent('TX_STATE_CHANGED', {
      txId,
      nextState: TX_STATES.CONFIRMED,
      actor: NODE_ID,
      reason: `Quorum confirmed (${grantedAcks.length}/${totalNodes} nodes). Final settlement committed to hash-chained WAL.`,
      acks: grantedAcks,
    });

    const committedTx = transactions.get(txId);
    await Promise.all(
      PEERS.map((peer) =>
        replicateToPeer(peer, '/internal/commit', {
          txId,
          nextState: TX_STATES.CONFIRMED,
          acks: grantedAcks,
          tx: committedTx,
          reason: `Committed by quorum via ${NODE_ID}`,
        })
      )
    );

    return {
      status: 200,
      payload: {
        quorumReached: true,
        duplicatePrevented: false,
        acks: grantedAcks,
        tx: committedTx,
        balances: getBalancesSnapshot(),
      },
    };
  });
}

// ---- Anti-Entropy Reconciliation Engine ----
async function runReconciliation() {
  const startedAt = Date.now();
  const report = {
    nodeId: NODE_ID,
    startedAt: new Date(startedAt).toISOString(),
    peersChecked: [],
    repairedMissing: [],
    advancedStates: [],
    conflictsFlagged: [],
    orphansFlagged: [],
    balanceAnomalies: [],
    converged: true,
  };

  if (faults.partitioned) {
    report.converged = false;
    report.error = `${NODE_ID} is currently partitioned from peers.`;
    return report;
  }

  // Fetch full state from reachable peers
  const peerStates = [];
  for (const peer of PEERS) {
    try {
      const res = await fetchJson(`${peer.url}/internal/sync-state`, { method: 'GET' }, 1500);
      if (res.ok && res.data) {
        peerStates.push({ peer, state: res.data });
        report.peersChecked.push({ id: peer.id, reachable: true, txCount: res.data.transactions.length, digest: res.data.digest });
      } else {
        report.peersChecked.push({ id: peer.id, reachable: false, reason: 'HTTP_ERROR' });
        report.converged = false;
      }
    } catch (err) {
      report.peersChecked.push({ id: peer.id, reachable: false, reason: err.name === 'AbortError' ? 'TIMEOUT' : err.message });
      report.converged = false;
    }
  }

  // Build global view by txId
  const globalById = new Map();
  for (const tx of transactions.values()) {
    globalById.set(tx.txId, [{ source: NODE_ID, tx }]);
  }
  for (const { peer, state } of peerStates) {
    for (const tx of state.transactions) {
      if (!globalById.has(tx.txId)) globalById.set(tx.txId, []);
      globalById.get(tx.txId).push({ source: peer.id, tx });
    }
  }

  // Compare & repair each transaction
  for (const [txId, entries] of globalById.entries()) {
    // Detect payload conflict across nodes
    const uniqueHashes = [...new Set(entries.map((e) => e.tx.payloadHash))];
    if (uniqueHashes.length > 1) {
      recordEvent('CONFLICT_FLAGGED', {
        key: `reconcile-conflict:${txId}`,
        txId,
        idempotencyKey: entries[0].tx.idempotencyKey,
        conflictType: 'CROSS_NODE_PAYLOAD_CONFLICT',
        reason: `Nodes hold differing payload hashes for ${txId}. Quarantined for manual operator review.`,
        details: entries.map((e) => ({ node: e.source, amount: e.tx.amount, to: e.tx.to, hash: e.tx.payloadHash })),
      });
      report.conflictsFlagged.push(txId);
      report.converged = false;
      continue;
    }

    // Choose highest-ranked state
    const best = entries.reduce((acc, cur) =>
      (STATE_RANK[cur.tx.state] || 0) > (STATE_RANK[acc.tx.state] || 0) ? cur : acc
    );

    const localTx = transactions.get(txId);

    // 1. Missing locally -> replay into local WAL & advance to best state
    if (!localTx) {
      const seedTx = {
        ...best.tx,
        state: TX_STATES.INITIATED,
        settled: false,
        holdApplied: false,
        reversed: false,
      };
      recordEvent('TX_INITIATED', { tx: seedTx });
      if (best.tx.state === TX_STATES.PENDING) {
        recordEvent('TX_HOLD_PLACED', { txId, from: seedTx.from, amount: seedTx.amount });
      }
      recordEvent('TX_STATE_CHANGED', {
        txId,
        nextState: best.tx.state,
        actor: NODE_ID,
        acks: best.tx.acks,
        reason: `Recovered missing transaction from ${best.source} during anti-entropy reconciliation.`,
      });
      report.repairedMissing.push({ txId, from: best.source, state: best.tx.state });
    } else if (
      (STATE_RANK[best.tx.state] || 0) > (STATE_RANK[localTx.state] || 0) ||
      (best.tx.state === TX_STATES.CONFIRMED && !localTx.settled) ||
      (best.tx.state === TX_STATES.REVERSED && !localTx.reversed)
    ) {
      // 2. Local state is stale -> advance monotonically
      recordEvent('TX_STATE_CHANGED', {
        txId,
        nextState: best.tx.state,
        actor: NODE_ID,
        acks: best.tx.acks,
        reason: `Advanced stale local state (${localTx.state} -> ${best.tx.state}) using peer ${best.source} quorum evidence.`,
      });
      report.advancedStates.push({ txId, from: localTx.state, to: best.tx.state, source: best.source });
    }

    // 3. Check for orphan PENDING across all reachable nodes (> 8s old or unconfirmed)
    const nowTx = transactions.get(txId);
    if (nowTx && nowTx.state === TX_STATES.PENDING) {
      const ageMs = Date.now() - new Date(nowTx.createdAt).getTime();
      if (ageMs > 5000) {
        recordEvent('TX_STATE_CHANGED', {
          txId,
          nextState: TX_STATES.UNRESOLVED_REVIEW,
          actor: NODE_ID,
          conflictType: 'ORPHAN_PENDING',
          reason: `Transaction stuck in PENDING for ${(ageMs / 1000).toFixed(1)}s with no quorum confirmation. Flagged for operator review.`,
        });
        report.orphansFlagged.push(txId);
      }
    }
  }

  // Push any local-only or higher-state txs to lagging peers? (Each peer also runs /reconcile)
  // Check final digest match with reachable peers
  const myDigest = computeLedgerDigest();
  for (const ps of report.peersChecked) {
    if (ps.reachable && ps.digest !== myDigest) {
      // Peer hasn't pulled yet — caller usually reconciles all nodes sequentially
    }
  }

  report.durationMs = Date.now() - startedAt;
  report.finalDigest = myDigest;
  report.unresolvedCount = unresolvedQueue.size;
  return report;
}

// ---- Manual Operator Resolution for Unresolved Queue ----
async function handleResolveUnresolved(txId, action, operatorNote = 'Manual operator resolution') {
  const tx = transactions.get(txId);
  if (!tx) return { status: 404, payload: { error: `Transaction ${txId} not found` } };

  const targetState =
    action === 'confirm'
      ? TX_STATES.CONFIRMED
      : action === 'reverse'
      ? TX_STATES.REVERSED
      : TX_STATES.FAILED;

  recordEvent('TX_STATE_CHANGED', {
    txId,
    nextState: targetState,
    actor: NODE_ID,
    reason: `Resolved by operator (${action.toUpperCase()}): ${operatorNote}`,
    resolution: { action, note: operatorNote, resolvedAt: new Date().toISOString() },
  });

  // Broadcast resolution to peers
  const updated = transactions.get(txId);
  await Promise.all(
    PEERS.map((peer) =>
      replicateToPeer(peer, '/internal/commit', {
        txId,
        nextState: targetState,
        tx: updated,
        acks: [...new Set([...(updated.acks || []), NODE_ID])],
        reason: `Operator resolution (${action}) propagated from ${NODE_ID}`,
      })
    )
  );

  return {
    status: 200,
    payload: {
      ok: true,
      tx: updated,
      balances: getBalancesSnapshot(),
    },
  };
}

// ---- HTTP Server ----
const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
    });
    return res.end();
  }

  const parsedUrl = new URL(req.url, `http://127.0.0.1:${PORT}`);
  const pathname = parsedUrl.pathname;

  try {
    // Health & node status
    if (req.method === 'GET' && pathname === '/health') {
      return sendJson(res, 200, {
        nodeId: NODE_ID,
        role: NODE_ROLE,
        port: PORT,
        pid: process.pid,
        status: faults.partitioned ? 'PARTITIONED' : 'HEALTHY',
        faults,
        clock: lamportClock,
        txCount: transactions.size,
        unresolvedCount: unresolvedQueue.size,
        walEntries: auditLog.length,
        walHeadHash: lastWalHash,
        digest: computeLedgerDigest(),
        startupRecovery,
      });
    }

    // Full node view for dashboard / inspection
    if (req.method === 'GET' && pathname === '/state') {
      return sendJson(res, 200, {
        nodeId: NODE_ID,
        role: NODE_ROLE,
        port: PORT,
        pid: process.pid,
        status: faults.partitioned ? 'PARTITIONED' : 'HEALTHY',
        faults,
        clock: lamportClock,
        digest: computeLedgerDigest(),
        walIntegrity: verifyWalIntegrity(),
        balances: getBalancesSnapshot(),
        transactions: [...transactions.values()].sort((a, b) => (b.createdAt > a.createdAt ? 1 : -1)),
        unresolved: [...unresolvedQueue.values()],
        auditLog: auditLog.slice(-60).reverse(),
      });
    }

    // Client-facing transaction submission
    if (req.method === 'POST' && pathname === '/tx') {
      const body = await readJsonBody(req);
      const result = await handleSubmitTransaction(body);
      return sendJson(res, result.status, result.payload);
    }

    // Internal Phase 1 prepare replication
    if (req.method === 'POST' && pathname === '/internal/prepare') {
      if (faults.partitioned) {
        return sendJson(res, 503, { accepted: false, reason: 'PARTITIONED' });
      }
      if (faults.delayConfirmMs > 0) {
        await sleep(faults.delayConfirmMs);
      }
      const body = await readJsonBody(req);
      const incoming = body.tx;
      if (!incoming || !incoming.txId) {
        return sendJson(res, 400, { accepted: false, reason: 'MISSING_TX' });
      }

      return withAccountLocks([incoming.from, incoming.to], async () => {
        const existing = transactions.get(incoming.txId);
        if (existing) {
          if (existing.payloadHash !== incoming.payloadHash) {
            recordEvent('CONFLICT_FLAGGED', {
              key: `prep-conflict:${incoming.txId}`,
              txId: incoming.txId,
              idempotencyKey: incoming.idempotencyKey,
              conflictType: 'PAYLOAD_CONFLICT',
              reason: 'Conflicting payload received during prepare phase.',
            });
            return sendJson(res, 409, { accepted: false, reason: 'PAYLOAD_CONFLICT' });
          }
          return sendJson(res, 200, { accepted: true, duplicate: true, nodeId: NODE_ID });
        }

        const existingKey = idempotencyIndex.get(incoming.idempotencyKey);
        if (existingKey && existingKey.payloadHash !== incoming.payloadHash) {
          return sendJson(res, 409, { accepted: false, reason: 'IDEMPOTENCY_CONFLICT' });
        }

        const seed = {
          ...incoming,
          state: TX_STATES.INITIATED,
          settled: false,
          holdApplied: false,
          reversed: false,
          acks: [...new Set([...(incoming.acks || []), NODE_ID])],
        };
        recordEvent('TX_INITIATED', { tx: seed, clock: body.clock });
        recordEvent('TX_HOLD_PLACED', { txId: incoming.txId, from: incoming.from, amount: incoming.amount });
        recordEvent('TX_STATE_CHANGED', {
          txId: incoming.txId,
          nextState: TX_STATES.PENDING,
          actor: body.senderNode || NODE_ID,
          reason: `Prepared via ${body.senderNode}`,
          acks: seed.acks,
        });
        return sendJson(res, 200, { accepted: true, nodeId: NODE_ID, clock: lamportClock });
      });
    }

    // Internal Phase 2 commit replication
    if (req.method === 'POST' && pathname === '/internal/commit') {
      if (faults.partitioned) {
        return sendJson(res, 503, { accepted: false, reason: 'PARTITIONED' });
      }
      if (faults.delayConfirmMs > 0) {
        await sleep(faults.delayConfirmMs);
      }
      const body = await readJsonBody(req);
      const { txId, nextState, tx: incomingTx, acks, reason } = body;

      if (!txId || !nextState) {
        return sendJson(res, 400, { accepted: false, reason: 'MISSING_FIELDS' });
      }

      const lockAccounts = incomingTx ? [incomingTx.from, incomingTx.to] : transactions.has(txId) ? [transactions.get(txId).from, transactions.get(txId).to] : ['__global__'];

      return withAccountLocks(lockAccounts, async () => {
        if (!transactions.has(txId) && incomingTx) {
          const seed = {
            ...incomingTx,
            state: TX_STATES.INITIATED,
            settled: false,
            holdApplied: false,
            reversed: false,
          };
          recordEvent('TX_INITIATED', { tx: seed, clock: body.clock });
          recordEvent('TX_HOLD_PLACED', { txId, from: seed.from, amount: seed.amount });
        }
        const current = transactions.get(txId);
        if (!current) {
          return sendJson(res, 404, { accepted: false, reason: 'TX_NOT_FOUND' });
        }
        if (current.state !== nextState || (nextState === TX_STATES.CONFIRMED && !current.settled)) {
          recordEvent('TX_STATE_CHANGED', {
            txId,
            nextState,
            actor: body.senderNode || NODE_ID,
            acks: acks || [],
            reason: reason || `Committed by ${body.senderNode}`,
          });
        }
        return sendJson(res, 200, { accepted: true, nodeId: NODE_ID, state: transactions.get(txId).state });
      });
    }

    // Internal sync snapshot for reconciliation
    if (req.method === 'GET' && pathname === '/internal/sync-state') {
      if (faults.partitioned) {
        return sendJson(res, 503, { error: 'PARTITIONED' });
      }
      return sendJson(res, 200, {
        nodeId: NODE_ID,
        clock: lamportClock,
        digest: computeLedgerDigest(),
        transactions: [...transactions.values()],
        balances: getBalancesSnapshot(),
      });
    }

    // Trigger anti-entropy reconciliation
    if (req.method === 'POST' && pathname === '/reconcile') {
      const report = await runReconciliation();
      return sendJson(res, 200, report);
    }

    // Operator resolves unresolved queue item
    if (req.method === 'POST' && pathname === '/unresolved/resolve') {
      const body = await readJsonBody(req);
      const result = await handleResolveUnresolved(body.txId, body.action || 'reverse', body.note);
      return sendJson(res, result.status, result.payload);
    }

    // Fault injection toggle
    if (req.method === 'POST' && pathname === '/faults') {
      const body = await readJsonBody(req);
      if (typeof body.partitioned === 'boolean') faults.partitioned = body.partitioned;
      if (typeof body.delayConfirmMs === 'number') faults.delayConfirmMs = Math.max(0, body.delayConfirmMs);
      if (typeof body.dropNextAck === 'boolean') faults.dropNextAck = body.dropNextAck;
      recordEvent('FAULT_CONFIG_UPDATED', { faults: { ...faults } });
      return sendJson(res, 200, { nodeId: NODE_ID, faults });
    }

    // Simulate on-disk WAL tampering (for auditability & integrity demo)
    if (req.method === 'POST' && pathname === '/demo/tamper-wal') {
      if (!fs.existsSync(WAL_PATH)) {
        return sendJson(res, 400, { error: 'No WAL entries yet. Submit a transaction first.' });
      }
      const backupPath = `${WAL_PATH}.bak`;
      const raw = fs.readFileSync(WAL_PATH, 'utf8');
      if (!fs.existsSync(backupPath)) {
        fs.writeFileSync(backupPath, raw, 'utf8');
      }
      const lines = raw.split(/\r?\n/).filter(Boolean);
      const last = JSON.parse(lines[lines.length - 1]);
      last.payload = { ...last.payload, _tamperedField: 'UNAUTHORIZED_EDIT_99999' };
      lines[lines.length - 1] = JSON.stringify(last);
      fs.writeFileSync(WAL_PATH, lines.join('\n') + '\n', 'utf8');
      const check = verifyWalIntegrity();
      return sendJson(res, 200, { nodeId: NODE_ID, tampered: true, walIntegrity: check });
    }

    // Restore original WAL backup after tamper demo
    if (req.method === 'POST' && pathname === '/demo/restore-wal') {
      const backupPath = `${WAL_PATH}.bak`;
      if (!fs.existsSync(backupPath)) {
        return sendJson(res, 400, { error: 'No backup found to restore.' });
      }
      fs.copyFileSync(backupPath, WAL_PATH);
      fs.unlinkSync(backupPath);
      const check = verifyWalIntegrity();
      return sendJson(res, 200, { nodeId: NODE_ID, restored: true, walIntegrity: check });
    }

    // Reset node state cleanly (for repeated demos/benchmarks)
    if (req.method === 'POST' && pathname === '/reset') {
      if (fs.existsSync(WAL_PATH)) fs.unlinkSync(WAL_PATH);
      if (fs.existsSync(`${WAL_PATH}.bak`)) fs.unlinkSync(`${WAL_PATH}.bak`);
      lastWalHash = 'GENESIS';
      walSeq = 0;
      lamportClock = 0;
      auditLog.length = 0;
      faults.partitioned = false;
      faults.delayConfirmMs = 0;
      faults.dropNextAck = false;
      applyEvent('WAL_RESET', {});
      return sendJson(res, 200, { nodeId: NODE_ID, reset: true });
    }

    return sendJson(res, 404, { error: 'Not found', pathname });
  } catch (err) {
    return sendJson(res, 500, { error: err.message, nodeId: NODE_ID });
  }
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(
    `[${NODE_ID}] (${NODE_ROLE}) listening on http://127.0.0.1:${PORT} | pid=${process.pid} | WAL replayed=${startupRecovery.replayed} (integrity=${startupRecovery.integrityOk})`
  );
});

process.on('SIGTERM', () => {
  server.close(() => process.exit(0));
});
