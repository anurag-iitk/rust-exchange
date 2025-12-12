# rust-exchange

Minimal production-minded single-shard exchange core in Rust.

Features:

- Single-threaded deterministic matching engine (price-time)
- Intrusive slab order storage to reduce allocations
- Binary WAL with group-commit flusher
- Snapshot hooks
- Simple JSON HTTP API (warp) for order submit/cancel
- Simulator to stress test

Build:

```bash
cargo build --release
```

# run server

```bash
cargo run --release
```

# run simulator (in separate terminal)
```bash
cargo run --bin sim
```

---

# Explanation — why these design choices (concise)
- **Rust** gives predictable performance, zero-cost abstractions and memory safety (no GC latency cycles). Good for low-latency matching core.  
- **Single-threaded shard**: eliminates lock contention and ensures deterministic matching; scale horizontally by sharding instruments.  
- **Slab + intrusive lists**: minimize allocations on hot-path — critical for tail latency.  
- **Binary WAL + group commit**: durability with low syscall overhead; batch `sync` lowers latency overhead per order.  
- **Tokio + warp for API**: convenient and production-ready for the control plane; replace with FIX / custom TCP acceptor for low-latency client connectivity.  
- **Broadcast trade channel**: simple way to connect market-data, clearing, and audit components.
