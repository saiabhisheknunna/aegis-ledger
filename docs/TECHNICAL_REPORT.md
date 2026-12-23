# AegisLedger — Technical Report

**Hackathon:** INVENTRA 2026 National Innovation Hackathon (AltairX Tech)  
**Problem Statement:** PS-02 — Fault-Tolerant Distributed Digital Payment Reconciliation System  
**Date:** December 2026

---

## 1. Executive Summary
Digital payment ecosystems span independent services (customer gateways, merchant acquirers, and payment processors). Under unreliable connectivity, retries, delayed confirmations, or process crashes, naive architectures produce duplicate debits, lost records, and silent balance drift.

**AegisLedger** implements a working, zero-dependency, 3-node distributed payment reconciliation prototype that enforces **zero duplicate financial effects**, **zero lost accepted records**, **atomic concurrency control**, **cryptographic auditability**, and **deterministic anti-entropy convergence** while surfacing ambiguous cases to a human-in-the-loop review queue rather than silently guessing settlement outcomes.

---

## 2. Target Users & Operational Constraints
- **Target Users:** Payment operations teams, reconciliation engineers, fintech reliability teams, simulated customers, and merchants verifying settlement status.
- **Constraints:**
  - Fictional accounts, balances, and transactions only (`₹36,000` closed-loop supply across 6 accounts).
  - No live financial rails, real credentials, or external API dependencies.
  - Zero external npm packages required — runs offline on Node.js v20+ (`v24.19.0` tested).
  - Complete failure containment: local acknowledgements must **never** be presented as final settlement.

---

## 3. System Design & Key Engineering Decisions

1. **Truly Independent OS Processes (`src/ledger-node.js`):**  
   Rather than simulating nodes as in-memory JS objects inside one process, `cluster.js` spawns three separate OS child processes listening on ports `4001`, `4002`, and `4003`, each with its own PID, memory space, Lamport logical clock, and disk-backed WAL (`data/<nodeId>.wal.jsonl`).
2. **Two-Phase Quorum Confirmation (Never Settle Locally):**  
   - **Phase 1 (`PREPARE`):** Reserves funds via an explicit `held` balance (`available = balance - held`) and transitions to `PENDING`. Replicates to peers.
   - **Phase 2 (`COMMIT`):** Transitions to `CONFIRMED` **only** once `≥ 2/3` node ACKs are persisted. If quorum is unreachable, the transaction is quarantined in `UNRESOLVED_REVIEW` with funds safely held.
3. **Idempotency Registry + Payload-Hash Conflict Detection:**  
   Every payment carries an `idempotencyKey` and canonical SHA-256 `payloadHash`. Exact retries return the cached original state (`duplicatePrevented: true`, 0 extra debits). Reusing a key with a *different* amount or recipient returns HTTP `409` and logs a `PAYLOAD_CONFLICT` entry for review without mutating balances.
4. **Per-Account FIFO Async Mutex:**  
   Before checking balance or applying a hold/settlement, each node acquires sorted per-account async locks (`[from, to].sort()`), eliminating race-condition overdrafts and deadlocks under concurrent bursts.
5. **SHA-256 Hash-Chained Write-Ahead Log (WAL):**  
   Every state mutation is appended synchronously to the node's JSONL WAL with `prevHash` → `entryHash` linkage. On crash/restart, the node replays the WAL and recomputes hash integrity, exposing any corruption immediately.
6. **Two-Pass Anti-Entropy Reconciliation:**  
   Nodes fetch `/internal/sync-state` digests from reachable peers, compare transaction sets, repair missing entries, monotonically advance stale states (`STATE_RANK`), detect cross-node payload hash mismatches, and flag `ORPHAN_PENDING` items exceeding TTL (`> 5s`) to `UNRESOLVED_REVIEW`.

---

## 4. Data Provenance & Evaluation Methodology
All test data consists of synthetic fictional accounts (`cust-alice`, `cust-bob`, `cust-carol`, `merch-metro`, `merch-cafe`, `merch-tech`) totaling exactly **₹36,000**.

`scripts/benchmark.js` runs an automated side-by-side comparison between:
- **Naive Baseline:** In-memory ledger without idempotency keys, mutex locking, WAL durability, or reconciliation.
- **AegisLedger:** Isolated 3-process cluster (`ports 4101–4103`) executing real HTTP traffic, real `SIGTERM` process termination, and WAL restart recovery.

### Measured Results (`2026-12-23T17:47:36.376Z`, Node `v24.19.0`, `win32/x64`)

| Metric | Naive Baseline | AegisLedger |
| :--- | :---: | :---: |
| Duplicate debits (1 original + 9 replays) | 9 | **0** |
| Concurrent overdraft violations (8 × ₹2,000 vs ₹10,000) | 3 | **0** (5/8 accepted) |
| Lost accepted records (hard node crash) | 10 | **0** |
| Balance discrepancy (cross-node drift) | ₹4,500 | **₹0** |
| Payload conflict detection (tampered replay) | Not supported | **Caught (HTTP 409)** |
| Availability during 1/3 node crash | N/A | **3/3 confirmed** |
| Reconciliation success & time | N/A | **100% converged in 261 ms** |
| SHA-256 WAL integrity after crash/restart | N/A | **VERIFIED** |
| Conservation of money (₹36,000 total) | Violated | **CONSERVED** |
| Throughput (30 quorum txs) | — | **24 tx/s** |
| Latency p50 / p95 | — | **46 ms / 48 ms** |

---

## 5. Known Failure Cases & Limitations
1. **Simultaneous Minority Partition + Concurrent Writes:** If 2 of 3 nodes are simultaneously partitioned or down, quorum (`2/3`) cannot be formed; AegisLedger prioritizes **consistency and safety over availability**, placing new transactions into `UNRESOLVED_REVIEW` until connectivity restores.
2. **Single-Host Simulation:** All three processes run on `127.0.0.1`; production deployment would require mTLS between hosts, separate physical failure domains, and Raft/Paxos consensus for leader election.
3. **Orphan Timeout Heuristic:** The demo uses a short `5s` TTL to flag orphan `PENDING` records during live judging; real payment rails typically use tiered SLA windows (e.g., 30s soft timeout, 24h auto-reversal escalation).
4. **WAL Compaction:** The append-only WAL is not yet log-compacted with periodic snapshots; for long-running production workloads, periodic snapshotting + log truncation would bound restart replay time.

---

## 6. Realistic Deployment Considerations
- Replace HTTP JSON peer links with **mTLS + signed JWT node identities** and rate-limiting.
- Persist WAL to **replicated NVMe / PostgreSQL with `synchronous_commit = on`**.
- Emit OpenTelemetry metrics (`reconcile_duration_ms`, `unresolved_queue_depth`, `wal_integrity_ok`, `conservation_drift`) to Prometheus/Grafana alerts.
- Enforce RBAC and dual-approval workflows on the `/unresolved/resolve` operator endpoint.
