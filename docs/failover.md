# Failover lab (you type the code)

**Docs only — implement in your editor.**  
This is a **separate demo** from Solo / Chain / Loop (shared ports — stop other demos first).

Goal: one destination, **three next hops** (primary / secondary / tertiary), like a CT/Mockstar getting three host IPs. Traffic fails over when you mark a hop down.

---

## Concept

**Today** your FIB is:

```text
dst 10 → Forward(port 1)     // one choice
```

**After:**

```text
dst 10 → [
  { port 1, priority 1, healthy }  // primary   → :9101
  { port 2, priority 2, healthy }  // secondary → :9102
  { port 3, priority 3, healthy }  // tertiary  → :9103
]
lookup = first healthy hop by ascending priority
```

`classify` / TX barely change. The smarts move into **FIB lookup + health**.

---

## Mutually exclusive demos

| Demo | Ports |
|---|---|
| Solo / Chain / Loop | `9000`, `9001`, … |
| **Failover** | `9000`, `9101`, `9102`, `9103` |

Stop other `dataplane_lab` processes before starting failover.

---

## Step 1 — Rewrite `fib.rs`

Replace the single `FibAction` storage with a next-hop list.

### Types

```rust
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FibAction {
    Forward(u8), // still what lookup returns to the pipeline
    Drop,
}

#[derive(Debug, Clone)]
pub struct NextHop {
    pub port_id: u8,
    /// 1 = primary, 2 = secondary, 3 = tertiary
    pub priority: u8,
    pub healthy: bool,
}

impl NextHop {
    pub fn new(port_id: u8, priority: u8) -> Self {
        Self {
            port_id,
            priority,
            healthy: true,
        }
    }
}

pub struct Fib {
    routes: HashMap<u8, Vec<NextHop>>,
}
```

### Why keep `FibAction`?

Pipeline already does `match fib.lookup(...) { Forward(port_id) | Drop }`.  
Lookup **collapses** the list to one action so `classify` stays simple.

### Methods to implement

```rust
impl Fib {
    pub fn new() -> Self { /* empty HashMap */ }

    /// Replace all next hops for dst; sort by priority ascending.
    pub fn install_path(&mut self, dst: u8, mut hops: Vec<NextHop>) {
        hops.sort_by_key(|h| h.priority);
        println!("[control] install dst={dst} -> {hops:?}");
        self.routes.insert(dst, hops);
    }

    pub fn withdraw(&mut self, dst: u8) { /* remove key */ }

    /// First healthy hop; if none → Drop.
    pub fn lookup(&self, dst: u8) -> FibAction {
        let Some(hops) = self.routes.get(&dst) else {
            return FibAction::Drop;
        };
        for hop in hops {
            if hop.healthy {
                return FibAction::Forward(hop.port_id);
            }
        }
        FibAction::Drop
    }

    /// Control plane: mark every NextHop with this port_id up/down.
    pub fn set_port_health(&mut self, port_id: u8, healthy: bool) {
        for hops in self.routes.values_mut() {
            for hop in hops.iter_mut() {
                if hop.port_id == port_id {
                    hop.healthy = healthy;
                    println!(
                        "[control] port {port_id} -> {}",
                        if healthy { "UP" } else { "DOWN" }
                    );
                }
            }
        }
    }

    pub fn status_lines(&self) -> Vec<String> {
        // optional: format "dst=.. port=.. pri=.. UP/DOWN" for debugging
        vec![]
    }
}
```

**Remove or stop using** old `install(dst, FibAction)` — or keep a thin wrapper:

```rust
pub fn install_single(&mut self, dst: u8, port_id: u8) {
    self.install_path(dst, vec![NextHop::new(port_id, 1)]);
}
```

Update `run_router`’s install loop (step 3) to use `install_path` / grouping.

`pipeline.rs` / `classify`: **no logic change** if `lookup` still returns `FibAction`.

---

## Step 2 — Extend `Forward` + add `failover()` config (`main.rs`)

Add priority to each forward:

```rust
struct Forward {
    dst: u8,
    port_id: u8,
    port_name: &'static str,
    peer: SocketAddr,
    priority: u8, // NEW — use 1 for solo/chain/loop (single hop)
}
```

Update every existing `Forward { ... }` to include `priority: 1`.

Add config (and CLI arm later):

```rust
fn failover() -> Self {
    Self {
        name: "failover",
        listen: "127.0.0.1:9000".parse().unwrap(),
        forwards: vec![
            Forward {
                dst: 10,
                port_id: 1,
                port_name: "primary",
                peer: "127.0.0.1:9101".parse().unwrap(),
                priority: 1,
            },
            Forward {
                dst: 10,
                port_id: 2,
                port_name: "secondary",
                peer: "127.0.0.1:9102".parse().unwrap(),
                priority: 2,
            },
            Forward {
                dst: 10,
                port_id: 3,
                port_name: "tertiary",
                peer: "127.0.0.1:9103".parse().unwrap(),
                priority: 3,
            },
        ],
        denies: vec![],
    }
}
```

Note: **same `dst: 10` three times** — that’s intentional.

In `main` match:

```rust
"failover" => run_router(RouterConfig::failover()),
```

---

## Step 3 — Build FIB from grouped forwards (`run_router`)

Import:

```rust
use fib::{Fib, NextHop};
```

Replace the loop that used `fib.install_single(...)` with:

```rust
    let mut fib = Fib::new();
    let mut ports = HashMap::new();
    // dst → list of next hops (failover has 3 entries for dst=10)
    let mut by_dst: HashMap<u8, Vec<NextHop>> = HashMap::new();

    for forward in cfg.forwards {
        by_dst
            .entry(forward.dst)
            .or_default()
            .push(NextHop::new(forward.port_id, forward.priority));

        ports.insert(
            forward.port_id,
            Port::new(forward.port_id, forward.port_name, forward.peer).expect("port"),
        );
    }

    for (dst, hops) in by_dst {
        fib.install_path(dst, hops);
    }
```

Why group? Three `Forward`s share `dst=10`; they must become **one** FIB entry with three next hops.  
If you keep calling `install_single` per forward, only the **last** hop for that dst remains.

---

## Step 4 — Share FIB + stdin control

Worker must **read** FIB; you must **write** health from stdin → wrap FIB:

```rust
let fib = Arc::new(Mutex::new(fib));
```

Worker (sketch):

```rust
let fib_w = Arc::clone(&fib);
// inside loop:
let mut c = counters.lock().unwrap();
let fib_guard = fib_w.lock().unwrap();
if let Some(job) = classify(pkt, &acl, &fib_guard, &mut c) {
    drop(fib_guard);
    drop(c);
    to_tx.send(job)...
}
```

Spawn a **control thread** (only for failover is fine; or always):

```text
read stdin lines
"down 1" → fib.lock().set_port_health(1, false)
"up 1"   → set_port_health(1, true)
"status" → print status_lines()
```

You’ll need:

```rust
use std::io::{self, BufRead};
```

Optional: add `enable_failover_cli: bool` on `RouterConfig` so only `failover()` turns the CLI on.

---

## Step 5 — Inject helper

```rust
fn run_inject_failover() {
    // bind :0, send to 127.0.0.1:9000
    // loop ~20 times: Packet::new(1, 10, 4, b"failover-N")
    // sleep ~400ms between sends so you can type "down 1" mid-burst
}
```

Wire `"inject-failover" => run_inject_failover()` in `main`.

---

## How to run (after it compiles)

```bash
# stop loop-b / chain / etc. first!

cargo run -- sink 9101    # T1 primary host
cargo run -- sink 9102    # T2 secondary
cargo run -- sink 9103    # T3 tertiary
cargo run -- failover     # T4 type: down 1
cargo run -- inject-failover  # T5
```

Expect: TX to `:9101`, then after `down 1` to `:9102`, etc.

---

## Step 6 — Modularize (after failover works)

Move code **you already typed**; don’t invent new behavior.

| New file | Move here |
|---|---|
| `config.rs` | `Forward`, `RouterConfig`, all `solo`/`chain_*`/`loop_*`/`failover` |
| `router.rs` | `run_router` |
| `inject.rs` | `run_inject*` + `run_sink` |
| `main.rs` | `mod` lines + `match` only |

In `main.rs`:

```rust
mod config;
mod router;
mod inject;
// ...existing mods...

use config::RouterConfig;
use router::run_router;
use inject::{run_inject, run_inject_chain, /* ... */, run_sink};
```

Make moved items `pub` as needed (`pub struct RouterConfig`, `pub fn run_router`, …).

---

## Checklist

1. [ ] `NextHop` + `install_path` / new `lookup` / `set_port_health` in `fib.rs`  
2. [ ] `priority` on `Forward`; fix existing configs to `priority: 1`  
3. [ ] `failover()` config + CLI arm  
4. [ ] Group forwards → `install_path` in `run_router`  
5. [ ] `Arc<Mutex<Fib>>` + stdin `down`/`up`/`status`  
6. [ ] `inject-failover`  
7. [ ] Run demo; confirm failover  
8. [ ] Split into `config` / `router` / `inject` modules  

When you’re stuck on a compile error, paste it in chat — we’ll fix it there without me writing into `src/`.
