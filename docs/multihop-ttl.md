# Multi-hop TTL demo

This lab shows why TTL exists: each hop decrements it; a routing **loop** cannot bounce a packet forever.

Related: wire format + `classify` TTL logic in `pipeline.rs`, UDP forwarding in `port.rs`.

---

## Important: separate demos

**Solo, Chain, and Loop are mutually exclusive** — they share UDP ports `9000` / `9001`.  
Run only one family at a time. Stop all `dataplane_lab` processes before switching.

Failover (primary/secondary/tertiary) is a **different** lab: see [`failover.md`](failover.md).

---

## Concepts

### Blackhole vs loop

| Failure | What happens | Symptom |
|---|---|---|
| **Blackhole** | No route / DROP / DENY | Packet disappears once |
| **Loop** | A → B → A → B → … | Packet circulates until TTL expires |

Without TTL, a loop can waste CPU/bandwidth forever. With TTL, the packet dies after N hops → `EXPIRED`.

### What “a hop” is here

Each **router process** that runs `classify` (decrement TTL, then forward) is one hop.

```text
inject → hop-a (:9000) → hop-b (:9001) → sink (:9101)
           ttl 4→3           ttl 3→2         deliver
```

### Two demos

1. **Chain** — healthy path across two routers to a sink  
2. **Loop** — hop-a and hop-b forward to each other; watch EXPIRE

---

## Topology

### Chain (happy path)

```text
inject                  hop-a                 hop-b                 sink
:ephemeral   ──UDP──►  :9000   ──UDP──►     :9001   ──UDP──►      :9101
                       FIB: 10→:9001         FIB: 10→:9101
```

### Loop (TTL saves you)

```text
inject ──► hop-a:9000 ◄──────────────► hop-b:9001
           FIB: 10→:9001                FIB: 10→:9000
```

Packet with `ttl=5` is forwarded at most 5 times, then one side prints `EXPIRED`.

---

## How to run

### Chain

```bash
# T1
cargo run -- sink 9101

# T2
cargo run -- chain-b

# T3
cargo run -- chain-a

# T4
cargo run -- inject-chain
```

Expect sink to show the packet with a **lower TTL** than injected (decremented once per hop).

### Loop

```bash
# T1
cargo run -- loop-b

# T2
cargo run -- loop-a

# T3
cargo run -- inject-loop
```

Watch both routers log RX/TX; eventually `EXPIRED` and the bouncing stops.

Solo router (previous lab) still works:

```bash
cargo run -- router
cargo run -- inject
```

---

## TTL accounting (chain example)

Inject: `src=1 dst=10 ttl=4 payload=chain`

| Stage | TTL in | After classify | Next |
|---|---|---|---|
| hop-a | 4 | 3 | forward to :9001 |
| hop-b | 3 | 2 | forward to :9101 |
| sink | 2 | (no classify) | print |
