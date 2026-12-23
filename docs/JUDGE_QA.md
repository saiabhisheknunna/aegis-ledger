# AegisLedger — Judge Q&A Cheat Sheet (PS-02)

Sharp, honest, engineering-first answers for the toughest questions judges ask during **INVENTRA 2026**.

---

### Q1. "Are these actually independent nodes, or just 3 objects in one file?"
> **Answer:** They are **3 genuinely separate OS child processes** spawned by `cluster.js` via `child_process.spawn`, each with its own PID, memory space, HTTP server (`:4001`, `:4002`, `:4003`), Lamport logical clock, and isolated disk WAL (`data/<nodeId>.wal.jsonl`). When we click **Crash Node**, we send a real `SIGTERM` that kills the OS process. The dashboard only reads from them and holds zero authoritative balances.

---

### Q2. "Why doesn't a payment immediately mark `CONFIRMED` on the receiving node?"
> **Answer:** PS-02 explicitly requires preventing a local or unverified acknowledgement from being presented as final settlement. We use a **two-phase quorum lifecycle**: Phase 1 reserves funds via a `held` balance (`available = balance - held`) and marks `PENDING`. Phase 2 transitions to `CONFIRMED` **only** once `≥ 2/3` nodes persist the prepare record. If quorum is unreachable, the transaction is quarantined as `UNRESOLVED_REVIEW` rather than falsely finalized.

---

### Q3. "What happens if an attacker or buggy client retries a payment with the same `idempotencyKey` — OR changes the amount?"
> **Answer:** Both cases are handled deterministically:
> - **Exact replay** (same `idempotencyKey` + same SHA-256 `payloadHash`): returns the cached original transaction with `duplicatePrevented: true` and **0 extra debits/credits**.
> - **Tampered replay** (same `idempotencyKey` + *different* `payloadHash`): returns **HTTP `409 Conflict`**, logs a `PAYLOAD_CONFLICT` record in the Unresolved Review Queue, and refuses to mutate any balance.

---

### Q4. "How do you prevent double-spends when 8 payments hit the same customer account at the exact same millisecond?"
> **Answer:** Each node acquires **per-account async FIFO mutex locks** in deterministic sorted order (`[from, to].sort()`) before reading available balance, placing a hold, or settling. Sorted lock ordering prevents deadlocks. In our live benchmark (`8 × ₹2,000` against `₹10,000`), the naive baseline committed 3 overdrafts while AegisLedger accepted **exactly 5/8** with **0 overdraft violations**.

---

### Q5. "How does this relate to CAP theorem?"
> **Answer:** During a network partition, AegisLedger chooses **CP (Consistency & Safety) over AP**. With **1 of 3 nodes** down or partitioned, the remaining 2/3 majority quorum stays available (`3/3` confirmed in our benchmark). With **2 of 3 nodes** unavailable, quorum cannot be formed so new transactions pause safely in `UNRESOLVED_REVIEW` rather than risking split-brain double-spends.

---

### Q6. "What if someone edits a node's WAL file on disk directly?"
> **Answer:** Every WAL record links `prevHash` → `entryHash` using SHA-256 starting from `GENESIS`. The **Simulate WAL Tamper** button demonstrates modifying a single field in the last record on disk: the dashboard immediately flips `WAL: VERIFIED` to `WAL: TAMPERED!` and reports the exact corrupted sequence number.

---

### Q7. "Did you fabricate any of the benchmark numbers?"
> **Answer:** No. Every single number comes directly from running `node scripts/benchmark.js` live against 3 real local HTTP processes. It writes raw JSON (`results/evaluation-results.json`) and Markdown (`results/evaluation-summary.md`) with timestamp, Node version, and platform. Judges can re-run it right in front of us in ~5 seconds.

---

### Q8. "What would you change to take this to production?"
> **Answer:** Four concrete upgrades: (1) Replace localhost HTTP with **mTLS + signed node identities** across separate availability zones, (2) add **Raft/Paxos** leader consensus with replicated storage (`synchronous_commit = on`), (3) add **periodic WAL snapshotting/compaction** to bound restart replay time, and (4) add **dual-approval RBAC + OpenTelemetry alerting** on the `/unresolved/resolve` operator workflow.
