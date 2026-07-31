#![allow(dead_code)]

mod acl;
mod counters;
mod fib;
mod packet;
mod pipeline;
mod port;
mod tx_job;

use acl::{Acl, AclVerdict};
use counters::Counters;
use fib::{Fib, NextHop};
use packet::Packet;
use pipeline::classify;
use port::Port;
use std::collections::HashMap;
use std::env;
use std::net::{SocketAddr, UdpSocket};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use tx_job::TxJob;

fn main() {
    let mut args = env::args().skip(1);
    let mode = args.next().unwrap_or_default();

    match mode.as_str() {
        "router" => run_router(RouterConfig::solo()),
        "chain-a" => run_router(RouterConfig::chain_a()),
        "chain-b" => run_router(RouterConfig::chain_b()),
        "loop-a" => run_router(RouterConfig::loop_a()),
        "loop-b" => run_router(RouterConfig::loop_b()),
        "inject" => run_inject(),
        "inject-chain" => run_inject_chain(),
        "inject-loop" => run_inject_loop(),
        "sink" => {
            let port: u16 = args
                .next()
                .expect("usage: sink <port>")
                .parse()
                .expect("port must be a number");
            run_sink(port);
        }
        "failover" => run_router(RouterConfig::failover()),
        _ => {
            eprintln!("Usage:");
            eprintln!("  Solo:  cargo run -- router | inject | sink <port>");
            eprintln!("  Chain: cargo run -- chain-a | chain-b | inject-chain | sink 9101");
            eprintln!("  Loop:  cargo run -- loop-a | loop-b | inject-loop");
            eprintln!("  NOTE: Solo / Chain / Loop share ports — run only ONE demo at a time.");
            eprintln!("  Failover: failover | inject-failover | sink 9101/9102/9103");
            eprintln!("  NOTE: demos share ports — run only ONE family at a time.");
        }
    }
}

/// One egress mapping installed into FIB + Port table
struct Forward {
    dst: u8,
    port_id: u8,
    port_name: &'static str,
    peer: SocketAddr,
    priority: u8,
}

struct RouterConfig {
    name: &'static str,
    listen: SocketAddr,
    forwards: Vec<Forward>,
    /// ACL deny rules (src, dst) -> deny/allow
    denies: Vec<(u8, u8)>,
}

impl RouterConfig {
    pub fn solo() -> Self {
        Self {
            name: "solo",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![
                Forward {
                    dst: 10,
                    port_id: 1,
                    port_name: "gw-earth",
                    peer: "127.0.0.1:9101".parse().unwrap(),
                    priority: 1,
                },
                Forward {
                    dst: 20,
                    port_id: 2,
                    port_name: "gw-sat",
                    peer: "127.0.0.1:9102".parse().unwrap(),
                    priority: 1,
                },
            ],
            denies: vec![(4, 10)],
        }
    }

    pub fn chain_a() -> Self {
        Self {
            name: "chain-a",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "gw-earth",
                peer: "127.0.0.1:9101".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![(4, 10)],
        }
    }

    /// Second hop: send dst=10 to sink
    fn chain_b() -> Self {
        Self {
            name: "chain-b",
            listen: "127.0.0.1:9001".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "to-sink",
                peer: "127.0.0.1:9101".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![],
        }
    }

    fn loop_a() -> Self {
        Self {
            name: "loop-a",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "to-loop-b",
                peer: "127.0.0.1:9001".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![],
        }
    }

    fn loop_b() -> Self {
        Self {
            name: "loop-b",
            listen: "127.0.0.1:9001".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "to-loop-a",
                peer: "127.0.0.1:9000".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![],
        }
    }

    /// CT / Mockstar style: one dst, three host next hops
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
}

fn run_router(cfg: RouterConfig) {
    let listen = cfg.listen;
    let socket = UdpSocket::bind(listen)
        .unwrap_or_else(|e| panic!("[{}] bind {listen} failed: {e}", cfg.name));
    println!("[{}] listening on {}", cfg.name, listen);

    let mut acl = Acl::new(AclVerdict::Allow);

    for (src, dst) in cfg.denies {
        acl.add_rule(src, dst, AclVerdict::Deny);
    }

    let mut fib = Fib::new();
    let mut ports = HashMap::new();
    // dst -> list of next hops (failover has 3 entries for dst=10)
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

    let name = cfg.name;
    let counters = Arc::new(Mutex::new(Counters::new()));

    let (to_worker_tx, to_worker_rx) = mpsc::sync_channel::<Packet>(32);
    let (to_tx_tx, to_tx_rx) = mpsc::sync_channel::<TxJob>(32);

    // Rx Thread: socket -> decode -> queue
    let counters_rx = Arc::clone(&counters);

    thread::spawn(move || {
        let mut buf = [0u8; 2048];
        loop {
            let (n, from) = match socket.recv_from(&mut buf) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("RX error: {e}");
                    break;
                }
            };

            println!("RX {n} bytes from {from}");

            match Packet::decode(&buf[..n]) {
                Ok(pkt) => {
                    if to_worker_tx.send(pkt).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    let mut c = counters_rx.lock().unwrap();
                    c.parse_errors += 1;
                    println!("[{name}] PARSE_ERR {:?} raw={:?}", e, &buf[..n]);
                }
            }
        }
    });

    // ----- Worker thread: TTL/ACL/FIB -> TX queue -----
    let counters_w = Arc::clone(&counters);
    let to_tx_tx_worker = to_tx_tx.clone();

    thread::spawn(move || {
        while let Ok(pkt) = to_worker_rx.recv() {
            let mut c = counters_w.lock().unwrap();
            if let Some(tx_job) = classify(pkt, &acl, &fib, &mut c) {
                drop(c); // unlock before send

                if to_tx_tx_worker.send(tx_job).is_err() {
                    break;
                }
            } else {
                println!(
                    "stats recv={} fwd={} drop={} deny={} expire={} parse={}",
                    c.received, c.forwarded, c.dropped, c.denied, c.expired, c.parse_errors
                );
            }
        }
    });

    // --- TX thread (main): own the ports ---
    // Drop our clone so TX can detect shutdown if workers exit
    drop(to_tx_tx);

    while let Ok(tx_job) = to_tx_rx.recv() {
        match tx_job {
            TxJob::Send { port_id, pkt } => match ports.get_mut(&port_id) {
                Some(port) => match port.transmit(&pkt) {
                    Ok(()) => {
                        let mut c = counters.lock().unwrap();
                        c.forwarded += 1;
                        println!(
                            "stats recv={} fwd={} drop={} deny={} expire={} parse={}",
                            c.received, c.forwarded, c.dropped, c.denied, c.expired, c.parse_errors
                        );
                    }
                    Err(e) => {
                        let mut c = counters.lock().unwrap();
                        c.dropped += 1;
                        println!("DROP tx error port {port_id} | {:?}", e);
                    }
                },
                None => {
                    let mut c = counters.lock().unwrap();
                    c.dropped += 1;
                    println!("DROP missing port {port_id}");
                }
            },
        }
    }
}

fn run_inject() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind inject :0");
    let router: SocketAddr = "127.0.0.1:9000".parse().expect("parse router addr");

    let packets = vec![
        Packet::new(1, 10, 4, b"ok-flow"),
        Packet::new(2, 20, 4, b"ok-other"),
        Packet::new(3, 99, 4, b"no-route"),
        Packet::new(4, 10, 4, b"blocked"),
        Packet::new(1, 10, 0, b"already-dead"),
    ];

    for pkt in packets {
        let bytes = pkt.encode();
        socket.send_to(&bytes, router).expect("send_to router");
        println!(
            "injected src={} dst={} ttl={} bytes={:?}",
            pkt.src, pkt.dst, pkt.ttl, bytes
        );
    }
}

fn run_inject_chain() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind inject");
    let hop_a: SocketAddr = "127.0.0.1:9000".parse().unwrap();

    let pkt = Packet::new(1, 10, 4, b"chain");
    let bytes = pkt.encode();
    socket.send_to(&bytes, hop_a).expect("send");
    println!("inject-chain -> {hop_a} ttl={} bytes={:?}", pkt.ttl, bytes);
}

fn run_inject_loop() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind inject");
    let hop_a: SocketAddr = "127.0.0.1:9000".parse().unwrap();

    // ttl=5 -> at most 5 forwards before dying
    let pkt = Packet::new(1, 10, 5, b"loop");
    let bytes = pkt.encode();
    socket.send_to(&bytes, hop_a).expect("send");
    println!("inject-loop -> {hop_a} ttl={} bytes={:?}", pkt.ttl, bytes);
}

fn run_sink(port: u16) {
    let addr = format!("127.0.0.1:{port}");
    let socket = UdpSocket::bind(&addr).expect("bind sink");
    println!("sink listening on {addr}");

    let mut buf = [0u8; 2048];
    loop {
        let (n, from) = socket.recv_from(&mut buf).expect("recv_from");
        match Packet::decode(&buf[..n]) {
            Ok(pkt) => println!(
                "SINK got from {from} | src={} dst={} ttl={} payload={:?}",
                pkt.src, pkt.dst, pkt.ttl, pkt.payload
            ),
            Err(e) => {
                println!("SINK parse error raw={:?} | {:?}", &buf[..n], e);
            }
        }
    }
}
