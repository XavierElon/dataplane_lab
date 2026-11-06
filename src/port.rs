use crate::packet::Packet;
use std::net::{SocketAddr, UdpSocket};

pub struct Port {
    pub id: u8,
    pub name: String,
    pub tx_count: u64,
    /// Where forwarded packets are sent (the "next hop")
    peer: SocketAddr,
    /// Socket we send from (can share one router socket conceptually;
    /// we bind an ephemeral local port per Port for simplicity)
    socket: UdpSocket,
}

impl Port {
    pub fn new(id: u8, name: impl Into<String>, peer: SocketAddr) -> std::io::Result<Self> {
        // Bind to 127.0.0.1:0 → OS picks an unused local UDP port
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        Ok(Self {
            id,
            name: name.into(),
            tx_count: 0,
            peer,
            socket,
        })
    }

    pub fn transmit(&mut self, pkt: &Packet) -> std::io::Result<()> {
        let bytes = pkt.encode();
        self.socket.send_to(&bytes, self.peer)?;
        self.tx_count += 1;
        let bytes = pkt.encode();
        println!(
            "TX port={} ({}) -> {} | src={} dst={} ttl={} bytes={:?}",
            self.id, self.name, self.peer, pkt.src, pkt.dst, pkt.ttl, bytes
        );
        Ok(())
    }

    pub fn transmit_raw(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.socket.send_to(bytes, self.peer)?;
        self.tx_count += 1;

        println!(
            "TX-RAW port = {} ({}) -> {} | bytes={:?}",
            self.id,
            self.name,
            self.peer,
            bytes.len()
        );
        Ok(())
    }

    pub fn peer(&self) -> SocketAddr {
        self.peer
    }
}
