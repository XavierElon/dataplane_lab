use crate::config::RouterConfig;
use crate::fib::{Fib, FibAction, NextHop};
use crate::health::{ProbeTarget, spawn_health_checker};
use crate::port::Port;
use std::collections::HashMap;
use std::io::{self, BufRead};
use std::net::UdpSocket;
use std::sync::{Arc, Mutex};
use std::thread;

const SERVICE_KEY: u8 = 10;

pub fn run_vip(cfg: RouterConfig) {
    let RouterConfig {
        name,
        listen,
        forwards,
        denies: _,
    } = cfg;

    let socket = UdpSocket::bind(listen).unwrap_or_else(|e| panic!("[{name}] bind failed: {e}"));

    println!("[{name}] listening on {listen}");

    let mut fib = Fib::new();

    let mut ports = HashMap::new();
    let mut by_dst: HashMap<u8, Vec<NextHop>> = HashMap::new();

    let probes: Vec<ProbeTarget> = forwards
        .iter()
        .map(|forward| ProbeTarget {
            port_id: forward.port_id,
            peer: forward.peer,
        })
        .collect();

    for forward in forwards {
        by_dst
            .entry(forward.dst)
            .or_default()
            .push(NextHop::new(forward.port_id, forward.priority));

        ports.insert(
            forward.port_id,
            Port::new(forward.port_id, forward.port_name, forward.peer).expect("create VIP port"),
        );
    }

    for (dst, hops) in by_dst {
        fib.install_path(dst, hops);
    }

    let fib = Arc::new(Mutex::new(fib));

    spawn_health_checker(Arc::clone(&fib), probes);

    // Tiny control-plane thread
    {
        let fib_control = Arc::clone(&fib);

        thread::spawn(move || {
            println!("Commands: down <id> | up <id> | status");

            let stdin = io::stdin();

            for line in stdin.lock().lines() {
                let Ok(line) = line else {
                    break;
                };

                let mut parts = line.split_whitespace();

                match (parts.next(), parts.next()) {
                    (Some("down"), Some(id)) => {
                        if let Ok(port_id) = id.parse::<u8>() {
                            fib_control.lock().unwrap().set_port_health(port_id, false);
                        }
                    }
                    (Some("up"), Some(id)) => {
                        if let Ok(port_id) = id.parse::<u8>() {
                            fib_control.lock().unwrap().set_port_health(port_id, true);
                        }
                    }
                    (Some("status"), None) => {
                        for line in fib_control.lock().unwrap().status_lines() {
                            println!("[status] {line}");
                        }
                    }
                    _ => {
                        println!("Commands: down <id> | up <id> | status");
                    }
                }
            }
        });
    }

    // Raw UDP dataplane
    let mut buffer = [0_u8; 65_535];
    let mut received = 0_u64;
    let mut forwarded = 0_u64;
    let mut dropped = 0_u64;

    loop {
        let (size, source) = socket.recv_from(&mut buffer).expect("receive VIP datagram");

        received += 1;

        // Lock only long enough to perform the lookup
        let action = fib.lock().unwrap().lookup(SERVICE_KEY);

        match action {
            FibAction::Forward(port_id) => {
                let Some(port) = ports.get_mut(&port_id) else {
                    dropped += 1;
                    println!("DROP: selected port {port_id} does not exist");
                    continue;
                };

                match port.transmit_raw(&buffer[..size]) {
                    Ok(()) => {
                        forwarded += 1;
                        println!(
                            "[{name}] RX {size} bytes from {source}; forwarded via port {port_id}"
                        );
                    }
                    Err(error) => {
                        dropped += 1;
                        println!("DROP: TX error on port {port_id}: {error}");
                    }
                }
            }
            FibAction::Drop => {
                dropped += 1;
                println!("DROP: no healthy next hop");
            }
        }

        println!("stats received={received} forwarded={forwarded} dropped={dropped}");
    }
}
