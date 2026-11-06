use crate::fib::Fib;
use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const CHECKERS: usize = 3;

struct PortVotes {
    ballot: [bool; CHECKERS],
    applied_up: bool,
}

struct HealthVotes {
    ports: HashMap<u8, PortVotes>,
}

pub struct ProbeTarget {
    pub port_id: u8,
    pub peer: SocketAddr,
}

pub fn spawn_health_checker(fib: Arc<Mutex<Fib>>, targets: Vec<ProbeTarget>) {
    let votes = Arc::new(Mutex::new(HealthVotes {
        ports: HashMap::new(),
    }));

    let targets = Arc::new(targets);

    for checker_id in 0..CHECKERS {
        let fib = Arc::clone(&fib);
        let votes = Arc::clone(&votes);
        let targets = Arc::clone(&targets);

        thread::spawn(move || {
            run_checker(checker_id, fib, votes, targets);
        });
    }
}

fn run_checker(
    checker_id: usize,
    fib: Arc<Mutex<Fib>>,
    votes: Arc<Mutex<HealthVotes>>,
    targets: Arc<Vec<ProbeTarget>>,
) {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind health checker");
    socket
        .set_read_timeout(Some(Duration::from_millis(200)))
        .expect("set probe timeout");
    let mut failures: HashMap<u8, u8> = HashMap::new();
    let mut successes: HashMap<u8, u8> = HashMap::new();

    loop {
        for target in targets.iter() {
            if probe(&socket, target.peer) {
                failures.insert(target.port_id, 0);
                let streak = successes.entry(target.port_id).or_insert(0);
                *streak = streak.saturating_add(1);
                if *streak == 3 {
                    record_vote(&votes, &fib, checker_id, target.port_id, true);
                }
            } else {
                successes.insert(target.port_id, 0);
                let streak = failures.entry(target.port_id).or_insert(0);
                *streak = streak.saturating_add(1);
                println!(
                    "[hci {checker_id}] port {} missed a probe ({streak}/3)",
                    target.port_id
                );
                if *streak == 3 {
                    record_vote(&votes, &fib, checker_id, target.port_id, false);
                }
            }
        }
        thread::sleep(Duration::from_millis(1000));
    }
}

fn record_vote(
    votes: &Mutex<HealthVotes>,
    fib: &Mutex<Fib>,
    checker_id: usize,
    port_id: u8,
    up: bool,
) {
    let mut guard = votes.lock().unwrap();
    let state = guard.ports.entry(port_id).or_insert(PortVotes {
        ballot: [true, true, true],
        applied_up: true,
    });

    state.ballot[checker_id] = up;
    let up_votes = state.ballot.iter().filter(|vote| **vote).count();
    let agreed_up = up_votes >= 2;
    let changed = state.applied_up != agreed_up;

    if changed {
        state.applied_up = agreed_up;
    }
    drop(guard);

    let word = if up { "UP" } else { "DOWN" };
    println!("[hci {checker_id}] port {port_id} vote {word} ({up_votes}/3 up)");

    if changed {
        println!(
            "[quorum] port {port_id} is {}",
            if agreed_up { "UP" } else { "DOWN" }
        );
        fib.lock().unwrap().set_port_health(port_id, agreed_up);
    }
}

fn probe(socket: &UdpSocket, peer: SocketAddr) -> bool {
    if socket.send_to(b"HCI-PING", peer).is_err() {
        return false;
    }

    let mut buf = [0u8; 32];
    loop {
        match socket.recv_from(&mut buf) {
            Ok((n, from)) => {
                if from == peer && &buf[..n] == b"HCI-PONG" {
                    return true;
                }
            }
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                return false;
            }
            Err(_) => return false,
        }
    }
}
