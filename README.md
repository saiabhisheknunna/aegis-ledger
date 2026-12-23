# AegisLedger — Fault-Tolerant Distributed Digital Payment Reconciliation System

> **INVENTRA 2026 National Innovation Hackathon · AltairX Tech · Problem Statement PS-02**

AegisLedger is a working, zero-dependency distributed payment reconciliation prototype running **three genuinely independent OS processes** over HTTP with durable **SHA-256 hash-chained Write-Ahead Logs (WAL)**, strict **quorum-backed transaction lifecycle management**, **idempotency + payload-conflict protection**, **per-account async mutex locking**, and **two-pass anti-entropy reconciliation** with an explicit **human-in-the-loop unresolved review queue**.

All accounts, balances, and transactions are **fictional simulated data only** (`₹36,000` closed-loop total). No real payments, credentials, or live financial systems are used.

---

## Quick Start (Zero Dependencies — Node.js 20+)

```bash
# 1. Start the 3 independent nodes + live dashboard
node src/cluster.js
```

Open **http://127.0.0.1:4000** in your browser.

Independent node processes running simultaneously:
- `node-customer` — **http://127.0.0.1:4001** (Customer Wallet Gateway / Issuer)
- `node-merchant` — **http://127.0.0.1:4002** (Merchant Acquirer)
- `node-processor` — **http://127.0.0.1:4003** (Payment Processor / Clearinghouse)

---

## Reproducible Demo Path

### Option A — Live Interactive Dashboard (`http://127.0.0.1:4000`)
1. Click **1. Concurrent Burst (5 Tx)** — executes 5 simultaneous cross-node payments across 3 merchants.
2. Click **2. Replay Last Request** — verifies idempotency (`duplicatePrevented: true`, **0** extra debits/credits).
3. Click **3. Inject Payload Conflict** — reuses the same key with a tampered amount (HTTP `409`, quarantined without mutating balances).
4. Click **Partition** on `node-processor` and **Crash Node** on `node-merchant` (real `SIGTERM` kill).
5. Send a payment — observe quorum behavior (never silently claims final settlement without quorum).
6. Click **Reconnect** on `node-processor`, **Restart & Replay WAL** on `node-merchant`, and **4. Simulate Delayed/Orphan PENDING**.
7. Click **5. Run Anti-Entropy Reconciliation** — all 3 nodes converge to identical digests, `ZERO DRIFT`, `₹36,000 Conserved`, and the orphan PENDING is explicitly surfaced in the **Unresolved Review Queue** for manual operator Confirm/Reverse.

### Option B — Headless CLI Walkthrough
```bash
# With `node src/cluster.js` running in another terminal:
node scripts/demo-walkthrough.js
```

### Option C — Reproduce Real Evaluation Benchmarks
```bash
node scripts/benchmark.js
```
Writes measured metrics to `results/evaluation-results.json` and `results/evaluation-summary.md` (automatically displayed on the dashboard).

---

## Latest Measured Results (Baseline vs AegisLedger)

| Metric | Naive Baseline | AegisLedger |
| :--- | :---: | :---: |
| Duplicate debits (1 original + 9 replays) | 9 | **0** |
| Concurrent overdraft violations (8 × ₹2,000 vs ₹10,000) | 3 | **0** (5/8 accepted) |
| Lost accepted records (hard node crash) | 10 | **0** |
| Balance discrepancy (cross-node drift) | ₹4,500 | **₹0** |
| Payload conflict detection | Not supported | **Caught (HTTP 409)** |
| Availability during 1/3 node crash | N/A | **3/3 confirmed** |
| Reconciliation success & time | N/A | **100% in 261 ms** |
| SHA-256 WAL integrity post-crash | N/A | **VERIFIED** |
| Throughput / Latency (p50 / p95) | — | **24 tx/s · 46 ms / 48 ms** |

---

## Repository Structure

```text
aegis-ledger/
├── src/
│   ├── shared.js              # FSM constants, SHA-256 hashing, HTTP helpers
│   ├── ledger-node.js         # Standalone independent node server (WAL, quorum, reconcile)
│   └── cluster.js             # Process supervisor, fault controller & dashboard server
├── public/
│   └── index.html             # 100% offline interactive live demo dashboard
├── scripts/
│   ├── benchmark.js           # Reproducible Naive Baseline vs AegisLedger evaluation suite
│   └── demo-walkthrough.js    # Headless CLI walkthrough of PS-02 required demo
├── docs/
│   ├── ARCHITECTURE.md        # System architecture & independent-node Mermaid diagram
│   └── TECHNICAL_REPORT.md    # Full INVENTRA 2026 technical report & failure analysis
└── results/
    ├── evaluation-results.json
    └── evaluation-summary.md
```

---

## Documentation
- [Architecture Diagram & Boundaries](docs/ARCHITECTURE.md)
- [Full Technical Report](docs/TECHNICAL_REPORT.md)
- [Raw Evaluation Summary](results/evaluation-summary.md)

---

## Attribution & Disclosures
- **Built during INVENTRA 2026** using pure Node.js (`v24.19.0`) built-in modules (`http`, `fs`, `path`, `crypto`, `child_process`) with **zero third-party runtime dependencies**.
- **AI Assistance**: Prototype scaffolding, documentation formatting, and benchmark harness generation were assisted by an AI coding assistant (Antigravity) and verified directly by executing the live 3-process cluster and benchmark suite.
- **Data Provenance**: Synthetic fictional accounts only (`INITIAL_ACCOUNTS` in `src/shared.js`, total closed-loop supply `₹36,000`).
- **Simulated Components**: Network partitions, confirmation delays, and node crashes are simulated locally on `127.0.0.1` ports `4001–4003`; no real banking rails, authentication tokens, or external APIs are connected.
