use crate::acl::{Acl, AclVerdict};
use crate::counters::Counters;
use crate::fib::{Fib, FibAction};
use crate::packet::Packet;
use crate::tx_job::TxJob;

pub fn classify(mut pkt: Packet, acl: &Acl, fib: &Fib, counters: &mut Counters) -> Option<TxJob> {
    counters.received += 1;

    if pkt.ttl == 0 {
        counters.expired += 1;
        println!(
            "EXPIRED src={} dst={} | {:?}",
            pkt.src, pkt.dst, pkt.payload
        );
        return None;
    }

    pkt.ttl -= 1;

    if acl.check(pkt.src, pkt.dst) == AclVerdict::Deny {
        counters.denied += 1;
        println!("DENY src={} dst={} | {:?}", pkt.src, pkt.dst, pkt.payload);
        return None;
    }

    match fib.lookup(pkt.dst) {
        FibAction::Forward(port_id) => Some(TxJob::Send { port_id, pkt }),
        FibAction::Drop => {
            counters.dropped += 1;
            println!("DROP src={} dst={} | {:?}", pkt.src, pkt.dst, pkt.payload);
            None
        }
    }
}

// pub fn process_packet(
//     mut pkt: Packet,
//     acl: &Acl,
//     fib: &Fib,
//     ports: &mut HashMap<u8, Port>,
//     counters: &mut Counters,
// ) {
//     counters.received += 1;

//     // TTL: expire before wasting ACL/FIB work
//     if pkt.ttl == 0 {
//         counters.expired += 1;
//         println!(
//             "EXPIRED src={} dst={} | {:?}",
//             pkt.src, pkt.dst, pkt.payload
//         );
//         return;
//     }

//     pkt.ttl -= 1;

//     if acl.check(pkt.src, pkt.dst) == AclVerdict::Deny {
//         counters.denied += 1;
//         println!("DENY src={} dst={} | {:?}", pkt.src, pkt.dst, pkt.payload);
//         return;
//     }

//     match fib.lookup(pkt.dst) {
//         FibAction::Forward(port_id) => match ports.get_mut(&port_id) {
//             Some(port) => match port.transmit(&pkt) {
//                 Ok(()) => counters.forwarded += 1,
//                 Err(e) => {
//                     counters.dropped += 1;
//                     println!(
//                         "DROP src={} dst={} | tx error on port {port_id}: {e}",
//                         pkt.src, pkt.dst
//                     )
//                 }
//             },
//             None => {
//                 counters.dropped += 1;
//                 println!(
//                     "DROP src={} dst={} | missing port {port_id}",
//                     pkt.src, pkt.dst
//                 );
//             }
//         },
//         FibAction::Drop => {
//             counters.dropped += 1;
//             println!("DROP src={} dst={} | {:?}", pkt.src, pkt.dst, pkt.payload);
//         }
//     }
// }
