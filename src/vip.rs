use crate::config::RouterConfig;
use crate::fib::{Fib, FibAction, NextHop};
use crate::health::{ProbeTarget, spawn_health_checker};
use crate::port::Port;
use std::collections::HashMap;
use std::io::{self, BufRead};
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const SERVICE_KEY: u8 = 10;

const IDLE: Duration = Duration::from_secs(5);

struct Session {
    port_id: u8,
    backend: SocketAddr,
    socket: UdpSocket,
    last_seen: Arc<Mutex<Instant>>,
    alive: Arc<AtomicBool>,
}

fn spawn_return_path(
    client: SocketAddr,
    backend: SocketAddr,
    vip: Arc<UdpSocket>,
    last_seen: Arc<Mutex<Instant>>,
    alive: Arc<AtomicBool>,
) -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind return path");
    socket
        .set_read_timeout(Some(Duration::from_millis(200)))
        .expect("session timeout");

    let tx = socket.try_clone().expect("clone session socket");

    thread::spawn(move || {
        let mut buf = [0u8; 65_535];

        loop {
            if !alive.load(Ordering::Relaxed) {
                break;
            }
            match socket.recv_from(&mut buf) {
                Ok((n, from)) if from == backend => {
                    *last_seen.lock().unwrap() = Instant::now();

                    if vip.send_to(&buf[..n], client).is_err() {
                        break;
                    }
                    println!("[session] {backend} -> {client} ({n} bytes)");
                }
                Ok(_) => {}
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        || error.kind() == io::ErrorKind::TimedOut =>
                {
                    let idle = last_seen.lock().unwrap().elapsed();
                    if idle > IDLE || !alive.load(Ordering::Relaxed) {
                        println!("[session] expire {client} -> {backend}");
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    tx
}

pub fn run_vip(cfg: RouterConfig) {
    let RouterConfig {
        name,
        listen,
        forwards,
        denies: _,
    } = cfg;

    let socket =
        Arc::new(UdpSocket::bind(listen).unwrap_or_else(|e| panic!("[{name}] bind failed: {e}")));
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

    let mut buffer = [0_u8; 65_535];
    let mut sessions: HashMap<SocketAddr, Session> = HashMap::new();
    let mut received = 0_u64;
    let mut forwarded = 0_u64;
    let mut dropped = 0_u64;

    loop {
        let (size, source) = socket.recv_from(&mut buffer).expect("receive VIP datagram");
        received += 1;
        let bytes = &buffer[..size];

        sessions.retain(|_, session| {
            let fresh = session.last_seen.lock().unwrap().elapsed() < IDLE;
            let healthy = fib.lock().unwrap().is_port_healthy(session.port_id);
            if fresh && healthy {
                true
            } else {
                session.alive.store(false, Ordering::Relaxed);
                false
            }
        });

        if let Some(session) = sessions.get_mut(&source) {
            *session.last_seen.lock().unwrap() = Instant::now();
            match session.socket.send_to(bytes, session.backend) {
                Ok(_) => {
                    forwarded += 1;
                    println!(
                        "[{name}] RX {size} bytes from {source}; stick port {}",
                        session.port_id
                    );
                }
                Err(error) => {
                    dropped += 1;
                    println!("DROP: session TX: {error}");
                }
            }
            println!("stats received={received} forwarded={forwarded} dropped={dropped}");
            continue;
        }

        let action = fib.lock().unwrap().lookup(SERVICE_KEY);
        let FibAction::Forward(port_id) = action else {
            dropped += 1;
            println!("DROP: no healthy next hop");
            println!("stats received={received} forwarded={forwarded} dropped={dropped}");
            continue;
        };

        let Some(backend) = ports.get(&port_id).map(|port| port.peer()) else {
            dropped += 1;
            println!("DROP: selected port {port_id} does not exist");
            println!("stats received={received} forwarded={forwarded} dropped={dropped}");
            continue;
        };

        let last_seen = Arc::new(Mutex::new(Instant::now()));
        let alive = Arc::new(AtomicBool::new(true));
        let tx = spawn_return_path(
            source,
            backend,
            Arc::clone(&socket),
            Arc::clone(&last_seen),
            Arc::clone(&alive),
        );

        match tx.send_to(bytes, backend) {
            Ok(_) => {
                forwarded += 1;
                println!(
                    "[{name}] RX {size} bytes from {source}; new session port {port_id} -> {backend}"
                );
                sessions.insert(
                    source,
                    Session {
                        port_id,
                        backend,
                        socket: tx,
                        last_seen,
                        alive,
                    },
                );
            }
            Err(error) => {
                alive.store(false, Ordering::Relaxed);
                dropped += 1;
                println!("DROP: TX error on port {port_id}: {error}");
            }
        }

        println!("stats received={received} forwarded={forwarded} dropped={dropped}");
    }
}
