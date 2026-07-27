use crate::packet::Packet;

pub enum TxJob {
    Send { port_id: u8, pkt: Packet },
}
