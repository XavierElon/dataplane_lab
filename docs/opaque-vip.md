# Opaque UDP VIP (CT / Mockstar-shaped)

**Separate demo** from Solo / Chain / Loop / toy-packet Failover.  
Stop other `dataplane_lab` processes first (or use different ports below).

## Goal

Forward **raw UDP bytes** (no toy header) to primary / secondary / tertiary hosts — same FIB health model as failover.

```text
CT / iperf3  →  VIP :5200  →  host1 :5201
                            →  host2 :5202
                            →  host3 :5203
```

Toy-packet demos (`router`, `failover` + `inject-*`) stay as they are.

## Why not decode `Packet`?

Production CT traffic is normal UDP/IP. Your lab header was for learning encode/decode. The VIP path treats the datagram as opaque: `recv_from` → pick NH → `send_to`.

## iperf3 note

iperf3 is **bidirectional**. A one-way forwarder breaks it (server replies never reach the client).

| Phase | What works |
|---|---|
| Step 1 (this) | One-way opaque forward + `down`/`up` + simple UDP sender |
| Step 2 (later) | Session/NAT table so replies return → real `iperf3 -u` |

## Ports (this demo only)

| Role | Address |
|---|---|
| VIP (your gw) | `127.0.0.1:5200` |
| primary | `127.0.0.1:5201` |
| secondary | `127.0.0.1:5202` |
| tertiary | `127.0.0.1:5203` |

## Steps (you type the code)

1. `Port::transmit_raw` — send `&[u8]` without encoding  
2. `config::vip()` — FIB dst=10 → three :520x hosts; listen :5200  
3. `run_vip` — simple loop: recv → lookup → send raw + stdin CLI  
4. Wire CLI + raw inject; prove failover with sinks on 5201/2/3  
5. Later: return path for iperf3  

## Step 2 — VIP configuration

Add `RouterConfig::vip()` inside the existing `impl RouterConfig` in
`src/config.rs`:

```rust
pub fn vip() -> Self {
    Self {
        name: "vip",
        listen: "127.0.0.1:5200".parse().unwrap(),
        forwards: vec![
            Forward {
                dst: 10,
                port_id: 1,
                port_name: "vip-primary",
                peer: "127.0.0.1:5201".parse().unwrap(),
                priority: 1,
            },
            Forward {
                dst: 10,
                port_id: 2,
                port_name: "vip-secondary",
                peer: "127.0.0.1:5202".parse().unwrap(),
                priority: 2,
            },
            Forward {
                dst: 10,
                port_id: 3,
                port_name: "vip-tertiary",
                peer: "127.0.0.1:5203".parse().unwrap(),
                priority: 3,
            },
        ],
        denies: vec![],
    }
}
```

All three entries intentionally use `dst: 10`: this is the internal service
key whose value is an ordered next-hop set. `run_vip` will look up key `10`
for every raw datagram because opaque UDP bytes do not contain the lab's
custom `dst` field.

## Step 3 — Raw VIP forwarding loop

Create `src/vip.rs`. The function:

1. Builds the same ordered FIB and port table as the toy router.
2. Shares the FIB with a small `down` / `up` / `status` control thread.
3. Receives a raw UDP datagram on `:5200`.
4. Uses service key `10` to select the best healthy port.
5. Calls `Port::transmit_raw` without parsing or changing the bytes.

Wire it into `main.rs` with `mod vip`, `use vip::run_vip`, and:

```rust
"vip" => run_vip(RouterConfig::vip()),
```

The existing `run_sink` cannot test this path because it calls
`Packet::decode`. Step 4 adds a raw sink and raw injector.

## Step 4 — Raw injector and raw sink

Add these two functions to `src/inject.rs`. They do not encode or decode the lab packet header.

```rust
pub fn run_raw_inject() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind raw inject");
    let vip: SocketAddr = "127.0.0.1:5200".parse().unwrap();

    for i in 0..20 {
        let payload = format!("raw-{i}");
        socket.send_to(payload.as_bytes(), vip).expect("send raw");
        println!("raw-inject #{i} -> {vip} bytes={payload:?}");
        thread::sleep(std::time::Duration::from_millis(400));
    }
}

pub fn run_raw_sink(port: u16) {
    let addr = format!("127.0.0.1:{port}");
    let socket = UdpSocket::bind(&addr).expect("bind raw sink");
    println!("raw sink listening on {addr}");

    let mut buf = [0u8; 2048];
    loop {
        let (n, from) = socket.recv_from(&mut buf).expect("recv raw");
        let text = String::from_utf8_lossy(&buf[..n]);
        println!("RAW SINK {addr} got {n} bytes from {from}: {text:?}");
    }
}
```

Wire them in `src/main.rs`:

```rust
use inject::{
    run_inject, run_inject_chain, run_inject_failover, run_inject_loop, run_raw_inject,
    run_raw_sink, run_sink,
};
```

```rust
"raw-inject" => run_raw_inject(),
"raw-sink" => {
    let port: u16 = args
        .next()
        .expect("usage: raw-sink <port>")
        .parse()
        .expect("port must be a number");
    run_raw_sink(port);
}
```

Run only this demo family:

```bash
cargo run -- raw-sink 5201
cargo run -- raw-sink 5202
cargo run -- raw-sink 5203
cargo run -- vip
cargo run -- raw-inject
```

On the VIP terminal, `down 1` moves later datagrams from `5201` to `5202`.
