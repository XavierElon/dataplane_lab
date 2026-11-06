#![allow(dead_code)]

mod acl;
mod config;
mod counters;
mod fib;
mod health;
mod inject;
mod packet;
mod pipeline;
mod port;
mod router;
mod tx_job;
mod vip;

use config::RouterConfig;
use inject::{
    run_echo_inject, run_inject, run_inject_chain, run_inject_failover, run_inject_loop,
    run_raw_inject, run_raw_sink, run_sink,
};
use router::run_router;
use std::env;
use vip::run_vip;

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
        "inject-failover" => run_inject_failover(),
        "sink" => {
            let port: u16 = args
                .next()
                .expect("usage: sink <port>")
                .parse()
                .expect("port must be a number");
            run_sink(port);
        }
        "failover" => run_router(RouterConfig::failover()),
        "vip" => run_vip(RouterConfig::vip()),
        "raw-inject" => run_raw_inject(),
        "raw-sink" => {
            let port: u16 = args
                .next()
                .expect("usage: raw-sink <port>")
                .parse()
                .expect("port must be a number");
            run_raw_sink(port);
        }
        "echo-inject" => run_echo_inject(),
        _ => {
            eprintln!("Usage:");
            eprintln!("  Solo:  cargo run -- router | inject | sink <port>");
            eprintln!("  Chain: cargo run -- chain-a | chain-b | inject-chain | sink 9101");
            eprintln!("  Loop:  cargo run -- loop-a | loop-b | inject-loop");
            eprintln!("  NOTE: Solo / Chain / Loop share ports — run only ONE demo at a time.");
            eprintln!("  Failover: failover | inject-failover | sink 9101/9102/9103");
            eprintln!("  NOTE: demos share ports — run only ONE family at a time.");
            eprintln!("  VIP:   vip | raw-inject | echo-inject | raw-sink 5201/5202/5203");
            eprintln!("  NOTE: echo-inject uses VIP 5200; raw-sink listens on 5201/5202/5203");
        }
    }
}
