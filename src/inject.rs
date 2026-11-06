use crate::packet::Packet;
use std::net::{SocketAddr, UdpSocket};
use std::thread;

pub fn run_inject() {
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

pub fn run_inject_chain() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind inject");
    let hop_a: SocketAddr = "127.0.0.1:9000".parse().unwrap();

    let pkt = Packet::new(1, 10, 4, b"chain");
    let bytes = pkt.encode();
    socket.send_to(&bytes, hop_a).expect("send");
    println!("inject-chain -> {hop_a} ttl={} bytes={:?}", pkt.ttl, bytes);
}

pub fn run_inject_loop() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind inject");
    let hop_a: SocketAddr = "127.0.0.1:9000".parse().unwrap();

    // ttl=5 -> at most 5 forwards before dying
    let pkt = Packet::new(1, 10, 5, b"loop");
    let bytes = pkt.encode();
    socket.send_to(&bytes, hop_a).expect("send");
    println!("inject-loop -> {hop_a} ttl={} bytes={:?}", pkt.ttl, bytes);
}

pub fn run_inject_failover() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind inject");
    let router: SocketAddr = "127.0.0.1:9000".parse().unwrap();

    for i in 0..20 {
        let payload = format!("failover-{i}");
        let pkt = Packet::new(1, 10, 4, payload.as_bytes());
        let bytes = pkt.encode();

        socket.send_to(&bytes, router).expect("send");
        println!("inject-failover #{i} ttl={} bytes={:?}", pkt.ttl, bytes);
        thread::sleep(std::time::Duration::from_millis(400));
    }
}

pub fn run_sink(port: u16) {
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
        let (n, from) = socket.recv_from(&mut buf).expect("recv_raw");
        let text = String::from_utf8_lossy(&buf[..n]);

        if &buf[..n] == b"HCI-PING" {
            socket.send_to(b"HCI-PONG", from).expect("heathy reply");
            continue;
        }

        if buf[..n].starts_with(b"ECHO ") {
            let mut reply = b"ECHO-REPLY ".to_vec();
            reply.extend_from_slice(&buf[5..n]);
            socket.send_to(&reply, from).expect("echo reply");
            println!("RAW SINK {addr} echo -> {from}");
            continue;
        }

        println!("RAW SINK {addr} got {n} bytes from {from}: {text:?}");
    }
}

pub fn run_echo_inject() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind echo inject");
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(1)))
        .expect("echo timeout");

    let vip: SocketAddr = "127.0.0.1:5200".parse().unwrap();
    let mut buf = [0u8; 2048];

    for i in 0..5 {
        let payload = format!("ECHO {i}");
        socket.send_to(payload.as_bytes(), vip).expect("send echo");
        match socket.recv_from(&mut buf) {
            Ok((n, from)) => {
                let text = String::from_utf8_lossy(&buf[..n]);
                println!("echo-inject #{i} reply from {from}: {text:?}");
            }
            Err(error) => println!("echo-inject #{i} no reply: {error}"),
        }
        thread::sleep(std::time::Duration::from_millis(400));
    }
}
