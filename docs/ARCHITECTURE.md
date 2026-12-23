# AegisLedger Architecture Diagram (PS-02)

> Explicitly illustrates the **three independent participating nodes**, isolated durable WAL storage, HTTP replication paths, fault-injection boundaries, and control-plane dashboard.

```mermaid
flowchart TB
    subgraph Client["User / Operator Layer"]
        UI["Interactive Live Demo Dashboard\nhttp://127.0.0.1:4000"]
        CLI["CLI Walkthrough & Benchmark\nscripts/demo-walkthrough.js · benchmark.js"]
    end

    subgraph ControlPlane["Cluster Supervisor & Fault Controller (src/cluster.js)"]
        SUP["Process Supervisor\n(spawn / SIGTERM crash / restart)"]
        REC["2-Pass Reconciliation Trigger\n& Drift Detector"]
    end

    subgraph Node1["Independent Process 1: node-customer (:4001)"]
        N1_API["HTTP Gateway\n/tx · /internal/* · /reconcile"]
        N1_LOCK["Per-Account FIFO Mutex\n+ Idempotency Registry"]
        N1_FSM["Strict Tx FSM\nINITIATED → PENDING → CONFIRMED/FAILED/REVERSED"]
        N1_WAL[("Isolated WAL\ndata/node-customer.wal.jsonl\nSHA-256 Hash Chain")]
    end

    subgraph Node2["Independent Process 2: node-merchant (:4002)"]
        N2_API["HTTP Gateway\n/tx · /internal/* · /reconcile"]
        N2_LOCK["Per-Account FIFO Mutex\n+ Idempotency Registry"]
        N2_FSM["Strict Tx FSM\n+ Unresolved Review Queue"]
        N2_WAL[("Isolated WAL\ndata/node-merchant.wal.jsonl\nSHA-256 Hash Chain")]
    end

    subgraph Node3["Independent Process 3: node-processor (:4003)"]
        N3_API["HTTP Gateway\n/tx · /internal/* · /reconcile"]
        N3_LOCK["Per-Account FIFO Mutex\n+ Idempotency Registry"]
        N3_FSM["Strict Tx FSM\n+ Clearing Quorum ACK"]
        N3_WAL[("Isolated WAL\ndata/node-processor.wal.jsonl\nSHA-256 Hash Chain")]
    end

    UI --> ControlPlane
    CLI --> ControlPlane
    SUP --> N1_API
    SUP --> N2_API
    SUP --> N3_API
    REC -.-> N1_API
    REC -.-> N2_API
    REC -.-> N3_API

    N1_API --> N1_LOCK --> N1_FSM --> N1_WAL
    N2_API --> N2_LOCK --> N2_FSM --> N2_WAL
    N3_API --> N3_LOCK --> N3_FSM --> N3_WAL

    N1_API <-->|"Phase 1 Prepare / Phase 2 Commit\n+ Anti-Entropy Sync"| N2_API
    N2_API <-->|"Phase 1 Prepare / Phase 2 Commit\n+ Anti-Entropy Sync"| N3_API
    N1_API <-->|"Phase 1 Prepare / Phase 2 Commit\n+ Anti-Entropy Sync"| N3_API
```

## Responsibility Boundaries

| Component | Process / Port | Owns | Failure Isolation |
| :--- | :--- | :--- | :--- |
| `node-customer` | Separate OS PID · `:4001` | Customer wallet balances, holds, WAL, idempotency | Can be partitioned, delayed, or killed independently |
| `node-merchant` | Separate OS PID · `:4002` | Merchant acquirer ledger, WAL, unresolved queue | Can be killed via `SIGTERM` and recovered via WAL replay |
| `node-processor` | Separate OS PID · `:4003` | Clearinghouse ledger, quorum vote, WAL | Partitioning isolates it without corrupting remaining 2/3 quorum |
| `cluster.js` | Supervisor · `:4000` | Process lifecycle, fault toggles, read-only dashboard | Does **not** store authoritative balances — reads live state from nodes |

## Transaction Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> INITIATED: Request accepted (idempotency checked)
    INITIATED --> FAILED: Insufficient available balance
    INITIATED --> PENDING: Funds reserved (hold placed)
    PENDING --> CONFIRMED: Quorum ACK (≥ 2/3 nodes)
    PENDING --> UNRESOLVED_REVIEW: Quorum unreachable / Orphan TTL exceeded
    UNRESOLVED_REVIEW --> CONFIRMED: Operator explicit confirm
    UNRESOLVED_REVIEW --> REVERSED: Operator explicit reverse & release hold
    CONFIRMED --> REVERSED: Explicit reversal (balance restored once)
```
