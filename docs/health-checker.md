# Health checker

The dataplane does not decide liveness by itself. Checkers probe each next hop and update the same FIB the VIP reads.

```text
hci 0 --HCI-PING--> host :5201
hci 1 --HCI-PING--> host :5201
hci 2 --HCI-PING--> host :5201
        │
        │ each checker: 3 misses or 3 replies → one vote
        │ FIB changes only when 2 of 3 votes agree
        ▼
VIP lookup skips unhealthy ports
```

One checker is done. It called `set_port_health` by itself, so one bad view moved traffic. The current step is a quorum of three.

## 1. Let the raw sink answer probes

In `run_raw_sink`, before printing customer bytes:

```rust
if &buf[..n] == b"HCI-PING" {
    socket.send_to(b"HCI-PONG", from).expect("health reply");
    continue;
}
```

A stopped sink cannot reply. That is the failure the checker detects.

## 2. `src/health.rs`

```rust
use crate::fib::Fib;
use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub struct ProbeTarget {
    pub port_id: u8,
    pub peer: SocketAddr,
}

pub fn spawn_health_checker(fib: Arc<Mutex<Fib>>, targets: Vec<ProbeTarget>) {
    thread::spawn(move || {
        let socket = UdpSocket::bind("127.0.0.1:0").expect("bind health checker");
        socket
            .set_read_timeout(Some(Duration::from_millis(200)))
            .expect("set probe timeout");

        let mut failures: HashMap<u8, u8> = HashMap::new();
        let mut successes: HashMap<u8, u8> = HashMap::new();

        loop {
            for target in &targets {
                if probe(&socket, target.peer) {
                    failures.insert(target.port_id, 0);
                    let streak = successes.entry(target.port_id).or_insert(0);
                    *streak = streak.saturating_add(1);
                    if *streak == 3 {
                        println!("[hci] port {} is UP", target.port_id);
                        fib.lock().unwrap().set_port_health(target.port_id, true);
                    }
                } else {
                    successes.insert(target.port_id, 0);
                    let streak = failures.entry(target.port_id).or_insert(0);
                    *streak = streak.saturating_add(1);
                    println!(
                        "[hci] port {} missed a probe ({streak}/3)",
                        target.port_id
                    );
                    if *streak == 3 {
                        println!("[hci] port {} is DOWN", target.port_id);
                        fib.lock().unwrap().set_port_health(target.port_id, false);
                    }
                }
            }
            thread::sleep(Duration::from_secs(1));
        }
    });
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
```

One checker socket probes every port. A late `HCI-PONG` from port 1 can still be in the socket when the next probe is waiting for port 2. That datagram is not a miss for port 2; keep reading until the reply is from `peer` or the 200 ms timeout fires. A single `recv_from` treats the leftover as a failed probe, the next success clears the streak, and the log stays at `(1/3)`.

`== 3` matters. The checker announces the transition once. Later misses keep the port down without rewriting the FIB on every probe.

## 3. Quorum of three

Replace `spawn_health_checker` in `src/health.rs`. Leave `probe` unchanged. `run_vip` still calls `spawn_health_checker` once.

Each checker has its own socket and its own streak. A streak of 3 casts one vote. Votes start `[true, true, true]` because the FIB starts healthy. `set_port_health` runs only when the agreed answer changes, which takes two votes.

```rust
const CHECKERS: usize = 3;

struct PortVotes {
    ballot: [bool; CHECKERS],
    applied_up: bool,
}

struct HealthVotes {
    ports: HashMap<u8, PortVotes>,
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
        thread::sleep(Duration::from_secs(1));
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
```

The first `vote DOWN` still shows `2/3 up`, and the VIP keeps using that port. The second `vote DOWN` drops the count to `1/3 up`, prints `[quorum] port N is DOWN`, and the next packet moves.

## 4. Start it from `run_vip`

Build the probe list from `forwards` before that vector is consumed:

```rust
let probes: Vec<ProbeTarget> = forwards
    .iter()
    .map(|forward| ProbeTarget {
        port_id: forward.port_id,
        peer: forward.peer,
    })
    .collect();
```

After `let fib = Arc::new(Mutex::new(fib));`:

```rust
spawn_health_checker(Arc::clone(&fib), probes);
```

Add `mod health;` in `main.rs`.

## Try it

```bash
cargo run -- raw-sink 5201
cargo run -- raw-sink 5202
cargo run -- raw-sink 5203
cargo run -- vip
cargo run -- raw-inject
```

Ctrl+C the `5201` sink. The VIP should log one `vote DOWN` while traffic is still on port 1. The second `vote DOWN` prints `[quorum] port 1 is DOWN`, and new `raw-N` lines should appear on `5202`.
