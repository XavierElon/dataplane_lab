use crate::acl::{Acl, AclVerdict};
use crate::config::RouterConfig;
use crate::counters::Counters;
use crate::fib::{Fib, NextHop};
use crate::packet::Packet;
use crate::pipeline::classify;
use crate::port::Port;
use crate::tx_job::TxJob;
use std::collections::HashMap;
use std::io::{self, BufRead};
use std::net::UdpSocket;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

pub fn run_router(cfg: RouterConfig) {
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

    // Wrap it for sharing
    let fib = Arc::new(Mutex::new(fib));

    let name = cfg.name;
    let counters = Arc::new(Mutex::new(Counters::new()));

    let (to_worker_tx, to_worker_rx) = mpsc::sync_channel::<Packet>(32);
    let (to_tx_tx, to_tx_rx) = mpsc::sync_channel::<TxJob>(32);

    // Failover CLI thread
    if name == "failover" {
        let fib_ctrl = Arc::clone(&fib);
        println!("[{name}] CLI: down <port_id> | up <port_id> | status");
        println!("[{name}] ports: 1=primary(:9101) 2=secondary(:9102) 3=tertiary(:9103)");

        thread::spawn(move || {
            let stdin = io::stdin();
            for line in stdin.lock().lines() {
                let Ok(line) = line else { break };
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }

                let mut parts = line.split_whitespace();

                match (parts.next(), parts.next()) {
                    (Some("down"), Some(id)) => {
                        if let Ok(port_id) = id.parse::<u8>() {
                            fib_ctrl.lock().unwrap().set_port_health(port_id, false);
                        } else {
                            println!("usage: down <port_id>");
                        }
                    }
                    (Some("up"), Some(id)) => {
                        if let Ok(port_id) = id.parse::<u8>() {
                            fib_ctrl.lock().unwrap().set_port_health(port_id, true);
                        } else {
                            println!("usage: up <port_id>");
                        }
                    }
                    (Some("status"), None) => {
                        for s in fib_ctrl.lock().unwrap().status_lines() {
                            println!("[status] {s}");
                        }
                    }
                    _ => println!("usage: down <port_id> | up <port_id> | status"),
                }
            }
        });
    }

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
    let fib_w = Arc::clone(&fib);
    let to_tx_tx_worker = to_tx_tx.clone();

    thread::spawn(move || {
        while let Ok(pkt) = to_worker_rx.recv() {
            let mut c = counters_w.lock().unwrap();
            let fib_guard = fib_w.lock().unwrap();

            if let Some(tx_job) = classify(pkt, &acl, &fib_guard, &mut c) {
                drop(fib_guard);
                drop(c);

                if to_tx_tx_worker.send(tx_job).is_err() {
                    break;
                }
            } else {
                println!(
                    "[{name}] stats recv={} fwd={} drop={} deny={} expire={} parse={}",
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
