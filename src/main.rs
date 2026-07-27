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
use fib::{Fib, FibAction};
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
        _ => {
            eprintln!("Usage:");
            eprintln!("  cargo run -- router | chain-a | chain-b | loop-a | loop-b");
            eprintln!("  cargo run -- inject | inject-chain | inject-loop");
            eprintln!("  cargo run -- sink <port>");
        }
    }
}

/// One egress mapping installed into FIB + Port table
struct Forward {
    dst: u8,
    port_id: u8,
    port_name: &'static str,
    peer: SocketAddr,
}

struct RouterConfig {
    name: &'static str,
    listen: SocketAddr,
    forwards: Vec<Forward>,
    /// ACL deny rules (src, dst) -> deny/allow
    denies: Vec<(u8, u8)>,
}

impl RouterConfig {
    pub fn solo() -> Self {}
}

fn run_router(cfg: RouterConfig) {
    let socket = UdpSocket::bind("127.0.0.1:9000").expect("bind router :9000");
    println!("router listening on 127.0.0.1:9000");

    let mut acl = Acl::new(AclVerdict::Allow);
    acl.add_rule(4, 10, AclVerdict::Deny);

    let mut fib = Fib::new();
    fib.install(10, FibAction::Forward(1));
    fib.install(20, FibAction::Forward(2));

    let mut ports = HashMap::new();
    ports.insert(
        1,
        Port::new(1, "gw-earth", "127.0.0.1:9101".parse().unwrap()).expect("port 1"),
    );
    ports.insert(
        2,
        Port::new(2, "gw-sat", "127.0.0.1:9102".parse().unwrap()).expect("port 2"),
    );

    let counters = Arc::new(Mutex::new(Counters::new()));

    // Bounded queues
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
                    println!("PARSE_ERR {:?} raw={:?}", e, &buf[..n]);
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
