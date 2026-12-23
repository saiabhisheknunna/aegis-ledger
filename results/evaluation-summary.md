# AegisLedger Evaluation Results (PS-02)

Generated: `2026-12-23T17:47:36.376Z`  
Runtime: `Node v24.19.0` on `win32/x64` (3 independent OS processes over HTTP)

| Metric | Naive Baseline | AegisLedger |
| :--- | :---: | :---: |
| **Duplicate debits** (1 original + 9 replay retries) | 9 | **0** |
| **Concurrent overdraft violations** (8 × ₹2,000 vs ₹10,000) | 3 | **0** (5/8 accepted) |
| **Lost accepted records** (hard node crash) | 10 | **0** |
| **Balance discrepancy** (cross-node drift) | ₹4500 | **₹0** |
| **Payload conflict detection** (tampered replay) | Not supported | **Caught (HTTP 409)** |
| **Availability during 1/3 node crash** | N/A | **3/3 confirmed** |
| **Reconciliation success & time** | N/A (no reconcile) | **100% converged in 261 ms** |
| **SHA-256 WAL integrity after crash/restart** | N/A | **VERIFIED** |
| **Conservation of money (₹36,000 total)** | Violated | **CONSERVED** |
| **Throughput (30 quorum txs)** | — | **24 tx/s** |
| **Latency p50 / p95** | — | **46 ms / 48 ms** |

> All numbers above were measured directly by `node scripts/benchmark.js` against live local processes using fictional accounts only.
