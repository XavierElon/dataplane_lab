# Pipeline concurrency (RX → worker → TX)

This doc explains the threaded router in `run_router`, how one packet moves through it, and what happens on DENY / EXPIRE paths.

Related code:

- `src/main.rs` — `run_router` (threads + channels)
- `src/pipeline.rs` — `classify` (TTL / ACL / FIB)
- `src/tx_job.rs` — message from worker to TX

---

## Big picture (what did not change)

The lab still works like this across processes:

```text
inject  →  router:9000  →  (maybe) sink :9101 / :9102
```

The router still does: receive bytes → decode → TTL/ACL/FIB → maybe UDP send.

**Concurrency only changes the inside of the router**, not inject/sink and not the wire format.

Keep all three modes:

| Mode | Role |
|---|---|
| `inject` | Sends packets into the router |
| `router` | Dataplane (now multi-threaded) |
| `sink` | Prints what got forwarded |

---

## Before vs after

**Before:** one loop did everything.

```text
recv → think → send → recv → think → send → …
```

If `send` is slow, you cannot `recv` the next packet.

**After:** three stages on an assembly line.

```text
 RX thread          Worker thread         TX (main thread)
 ─────────          ─────────────         ────────────────
 listen UDP         TTL / ACL / FIB       own the ports
 decode bytes       decide: drop or send? actually send UDP
 put Packet         put TxJob             bump forwarded
 on queue #1        on queue #2
```

A **channel** (`mpsc::sync_channel`) is a thread-safe queue: one end `send`s, the other `recv`s.

---

## Who owns what

| Piece | Owner | Why |
|---|---|---|
| Listen socket `:9000` | RX thread | Only RX reads it |
| ACL + FIB | Worker thread | Only worker decides |
| Ports / TX sockets | Main (TX) | Only TX sends |
| Counters | Shared `Arc<Mutex<Counters>>` | All stages update stats |

Rust will not let three threads freely mutate the same `HashMap` of ports. Splitting ownership avoids that.

---

## Rust pieces (short glossary)

| Construct | Meaning here |
|---|---|
| `mpsc::sync_channel(32)` | Bounded queue (capacity 32). Full queue → `send` waits (**backpressure**). |
| `to_worker_tx` / `to_worker_rx` | RX → worker queue of `Packet` |
| `to_tx_tx` / `to_tx_rx` | Worker → TX queue of `TxJob` |
| `thread::spawn` + `move` | Run closure on another thread; it takes ownership of captured values |
| `Arc<Mutex<T>>` | Shared counters: `Arc` = shared ownership, `Mutex` = one updater at a time |
| `Arc::clone` | Extra handle to the same counters (cheap), not a deep copy |
| `TxJob::Send { port_id, pkt }` | Note to TX: “send this packet out this logical port” |
| `drop(to_tx_tx)` | Drop main’s sender clone so TX can finish if all senders are gone |

---

## Follow one FORWARD packet (`1 → 10`, “ok-flow”)

1. **Inject** encodes the packet and UDP-sends it to `127.0.0.1:9000`.

2. **RX thread**
   - `recv_from` gets the bytes
   - `Packet::decode` → `Packet`
   - `to_worker_tx.send(pkt)` → onto queue #1  
   RX does **not** look at ACL/FIB.

3. **Worker thread**
   - `to_worker_rx.recv()` takes the `Packet`
   - calls `classify(...)`
   - FIB says dst `10` → `Forward(1)`
   - returns `Some(TxJob::Send { port_id, pkt })` where `port_id` is `1`  
     (not hardcoded — see below)
   - `to_tx_tx_worker.send(tx_job)` → onto queue #2  
   Worker does **not** touch ports/sockets.

4. **TX (main)**
   - `to_tx_rx.recv()` gets the job
   - `ports.get_mut(&1)` → `gw-earth`
   - `port.transmit` → UDP to `127.0.0.1:9101`
   - sink prints it; counters `forwarded += 1`

### Where `Some(TxJob::Send { port_id: 1, pkt })` comes from

You will not see `port_id: 1` hard-coded in `classify`. You see:

```rust
match fib.lookup(pkt.dst) {
    FibAction::Forward(port_id) => Some(TxJob::Send { port_id, pkt }),
    // ...
}
```

For this packet, `fib.lookup(10)` yields `Forward(1)`, so `port_id` is `1`.  
For dst `20`, it would be `port_id: 2`.

---

## Worker loop line-by-line

From `run_router` in `main.rs` (worker `thread::spawn`):

```rust
let counters_w = Arc::clone(&counters);
```

Extra handle to the shared counters for this thread.

```rust
let to_tx_tx_worker = to_tx_tx.clone();
```

Clone of the TX-queue **sender**. Worker needs it to push `TxJob`s. Main also had a sender; it `drop`s its clone later.

```rust
thread::spawn(move || {
```

Start the worker thread. `move` means this closure owns `counters_w`, `to_worker_rx`, `acl`, `fib`, `to_tx_tx_worker`.

```rust
    while let Ok(pkt) = to_worker_rx.recv() {
```

Block until RX sends a `Packet`, or exit the loop if the RX sender was dropped / channel closed.

```rust
        let mut c = counters_w.lock().unwrap();
```

Lock shared counters so this thread can update them safely.

```rust
        if let Some(tx_job) = classify(pkt, &acl, &fib, &mut c) {
```

Run the hot-path decision.  
- `Some(job)` → packet should be transmitted  
- `None` → packet finished here (expire / deny / drop)

```rust
            drop(c); // unlock before send
```

Release the mutex **before** sending on the channel. Holding a lock across `send` can stall other threads longer than needed (and is a deadlock hazard in richer designs).

```rust
            if to_tx_tx_worker.send(tx_job).is_err() {
                break;
            }
```

Hand the job to TX. `Err` means TX’s receiver is gone → shut down worker.

```rust
        } else {
            println!(/* stats */);
        }
```

`classify` returned `None`: packet was expired/denied/dropped. Print stats; do **not** send anything to TX.

```rust
    }
});
```

End of worker loop / thread.

### What `classify` does (same thread, called each packet)

1. `received += 1`
2. If `ttl == 0` → `expired += 1`, return `None`
3. `ttl -= 1`
4. If ACL deny → `denied += 1`, return `None`
5. FIB lookup:
   - `Forward(port_id)` → return `Some(TxJob::Send { port_id, pkt })`
   - no route / Drop → `dropped += 1`, return `None`

---

## DENY packet step-by-step (`4 → 10`, “blocked”)

Control plane installed: `acl.add_rule(4, 10, Deny)` and `fib.install(10, Forward(1))`.

```text
inject
  │  encode + UDP to :9000
  ▼
RX
  │  decode OK → Packet { src:4, dst:10, ttl:4, ... }
  │  send Packet on queue #1
  ▼
Worker
  │  classify:
  │    received += 1
  │    ttl != 0 → ttl becomes 3
  │    acl.check(4, 10) → Deny
  │    denied += 1
  │    print DENY
  │    return None
  │
  │  ✗ nothing sent on queue #2
  ▼
TX
  (idle for this packet — never hears about it)
  ▼
sink :9101
  (receives nothing for this packet)
```

**Takeaway:** ACL runs before FIB. Even though dst `10` has a route to port 1, policy kills the packet in the worker. TX and sinks never see it.

---

## EXPIRE packet step-by-step (`1 → 10`, `ttl: 0`, “already-dead”)

```text
inject
  │  encode + UDP to :9000
  ▼
RX
  │  decode OK → Packet { src:1, dst:10, ttl:0, ... }
  │  send Packet on queue #1
  ▼
Worker
  │  classify:
  │    received += 1
  │    ttl == 0 → expired += 1
  │    print EXPIRED
  │    return None          ← never decrements, never ACL, never FIB
  │
  │  ✗ nothing sent on queue #2
  ▼
TX / sinks
  (never see this packet)
```

**Takeaway:** TTL is checked first so dead packets do not waste ACL/FIB work and cannot loop forever if a path is misconfigured.

Contrast with a packet that arrives with `ttl: 1`:

- Not expired on arrival
- Decremented to `0`
- May still FORWARD on **this** hop (last hop delivery)
- The encoded bytes on the wire leave with `ttl: 0` for the next device

---

## DROP (no route) for comparison (`3 → 99`)

Same as DENY through RX → worker, but `classify` passes ACL, then `fib.lookup(99)` misses → `Drop` → `dropped += 1` → `None` → no TX.

---

## One-line summary

**RX receives, worker decides, TX sends — connected by queues.**

---

## What to add next

Recommended order from here:

1. **Multi-hop TTL demo** — see [`multihop-ttl.md`](multihop-ttl.md) (this is the current exercise).

2. **QUIC control channel**  
   Keep UDP for data; use your existing `quic` lab ideas so a controller can `install` / `withdraw` FIB (and ACL) **while the router is running** — real control plane vs data plane split.

3. **Richer backpressure / batching**  
   Shrink channel capacity to `1`, flood inject, observe RX blocking; or batch multiple packets per worker wake-up.

4. **Later:** parse more header fields, metrics export, or kernel-adjacent paths (eBPF/XDP) once this model feels boring.
