# dataplane_lab

A small educational packet dataplane in Rust. The goal is to learn how real systems separate **control plane** (install policy/routes) from **data plane** (apply them to every packet), then grow toward networked I/O (UDP) and a live control channel (QUIC).

This README is the living design doc — updated as features land.

---

## Mental model

```text
                    CONTROL PLANE (slow path)
                 install / withdraw ACL + FIB
                              │
                              ▼
  ┌─────────┐    ┌─────┐    ┌─────┐    ┌───────┐
  │ Ingress │───►│ ACL │───►│ FIB │───►│ Ports │───► Egress
  └─────────┘    └─────┘    └─────┘    └───────┘
       DATA PLANE (hot path: every packet)
```

With UDP (step 2):

```text
inject ──UDP──► router:9000 ──decode──► TTL/ACL/FIB ──encode──► UDP ──► sink:9101/9102
```

| Plane | Role | In this lab |
|---|---|---|
| **Control plane** | Decide *what* the network should do | `acl.add_rule`, `fib.install` / `fib.withdraw` |
| **Data plane** | Do it for *each* packet | `pipeline::process_packet` |

Inspired by systems like Project Kuiper’s software-defined path (terminal ↔ satellite ↔ gateway), but intentionally tiny and local so the ideas stay clear.

---

## Current status

**Implemented:**

- Modular ACL → FIB → Port pipeline
- Wire format: `Packet::encode` / `Packet::decode`
- TTL expire + decrement on the hot path (basics of “item 3”)
- Counters: received / forwarded / dropped / denied / expired / parse_errors
- UDP modes: `router`, `inject`, `sink`

**Implemented (concurrency):**

- Pipeline concurrency: RX → channel → worker → channel → TX  
  Deep dive: [`docs/pipeline-concurrency.md`](docs/pipeline-concurrency.md)

**In progress / next (you implement — chat + docs, not auto-edited src):**

- **Quorum of three health checkers** — [`docs/health-checker.md`](docs/health-checker.md)  
- Later: return path for real `iperf3 -u`  

**Already done:**

- One health checker — [`docs/health-checker.md`](docs/health-checker.md)  
- Opaque UDP VIP — [`docs/opaque-vip.md`](docs/opaque-vip.md)  
- Failover (3 next hops) — [`docs/failover.md`](docs/failover.md)  
- Multi-hop Solo / Chain / Loop — [`docs/multihop-ttl.md`](docs/multihop-ttl.md)  
- Concurrency — [`docs/pipeline-concurrency.md`](docs/pipeline-concurrency.md)  
- Modular `config` / `router` / `inject`

---

## Module layout

```text
src/
  main.rs       # CLI modes: router | inject | sink
  packet.rs     # Packet + wire encode/decode
  acl.rs        # access control list
  fib.rs        # forwarding information base
  port.rs       # egress port (UDP send_to)
  pipeline.rs   # hot-path: TTL → ACL → FIB → Port
  counters.rs   # dataplane stats
```

---

## Wire format

```text
Offset  Size  Field
------  ----  -----
0       1     src
1       1     dst
2       1     ttl
3       1     payload_len
4..     N     payload bytes (N == payload_len)
```

```text
UDP datagram bytes ──decode──► Packet ──pipeline──► encode ──► UDP datagram
```

**TTL:** if `ttl == 0` on arrival → expire; else decrement, then ACL/FIB. Prevents permanent loops.

**Parse errors:** truncated or bad length → count `parse_errors`, do not crash.

---

## Pipeline stages

1. `received += 1`
2. **TTL** — 0 → `EXPIRED`
3. Decrement TTL
4. **ACL** — deny → `DENY`
5. **FIB**
   - `Forward(port)` + port exists → UDP TX
   - missing port / no route → `DROP`

---

## UDP roles (step 2)

| Mode | Address | Job |
|---|---|---|
| `router` | `127.0.0.1:9000` | RX datagrams, run pipeline, TX to peer ports |
| `sink <port>` | e.g. `9101` | Print whatever is forwarded to it |
| `inject` | sends to `:9000` | Encode lab packets and fire them at the router |

Port mapping in the router:

| Logical port id | Name | Sends to |
|---|---|---|
| 1 | `gw-earth` | `127.0.0.1:9101` |
| 2 | `gw-sat` | `127.0.0.1:9102` |

### How to run (4 terminals)

```bash
# T1 — sinks
cargo run -- sink 9101

# T2
cargo run -- sink 9102

# T3 — dataplane
cargo run -- router

# T4 — traffic
cargo run -- inject
```

---

## Demo traffic (`inject`)

| Packet | Expected |
|---|---|
| `1 → 10` | FORWARD → sink 9101 |
| `2 → 20` | FORWARD → sink 9102 |
| `3 → 99` | DROP (no route) on router |
| `4 → 10` | DENY on router |
| `ttl=0` | EXPIRE on router |

---

## Control plane vs data plane

| Action | Plane | Frequency |
|---|---|---|
| `fib.install` / `acl.add_rule` | Control | Rare (startup for now) |
| `lookup` / `check` / UDP forward | Data | Every packet |

---

## Roadmap

| Step | Feature | Learning focus |
|---|---|---|
| ✅ | Fake packets + FIB | Match-action loop |
| ✅ | FIB as table | CP vs DP |
| ✅ | ACL before FIB | Stacked tables |
| ✅ | Modules + ports | Structure, egress abstraction |
| ✅ | Bytes + TTL | Framing, hop limit, `Result` |
| ✅ | UDP RX/TX | Real sockets, multi-process lab |
| ✅ | Channels / workers | RX∥worker∥TX, backpressure — see `docs/pipeline-concurrency.md` |
| 🔄 | Multi-hop TTL demo | Chain + loop — see `docs/multihop-ttl.md` |
| ⬜ | QUIC control channel | Live `install`/`withdraw` |

---

## Rust concepts practiced

- Structs, enums, `match`, modules
- `HashMap` tables
- `&[u8]` / `Vec<u8>`, `Result` parse errors
- `std::net::UdpSocket`, `SocketAddr`
- CLI args with `std::env::args`

---

## Non-goals (for now)

- Real Ethernet/IP stacks  
- Kernel bypass (DPDK / AF_XDP / eBPF)  
- Performance optimization  
- Authenticated control-plane updates  
