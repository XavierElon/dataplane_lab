use std::net::SocketAddr;

pub struct Forward {
    pub dst: u8,
    pub port_id: u8,
    pub port_name: &'static str,
    pub peer: SocketAddr,
    pub priority: u8,
}

pub struct RouterConfig {
    pub name: &'static str,
    pub listen: SocketAddr,
    pub forwards: Vec<Forward>,
    pub denies: Vec<(u8, u8)>,
}

impl RouterConfig {
    pub fn solo() -> Self {
        Self {
            name: "solo",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![
                Forward {
                    dst: 10,
                    port_id: 1,
                    port_name: "gw-earth",
                    peer: "127.0.0.1:9101".parse().unwrap(),
                    priority: 1,
                },
                Forward {
                    dst: 20,
                    port_id: 2,
                    port_name: "gw-sat",
                    peer: "127.0.0.1:9102".parse().unwrap(),
                    priority: 1,
                },
            ],
            denies: vec![(4, 10)],
        }
    }

    pub fn chain_a() -> Self {
        Self {
            name: "chain-a",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "gw-earth",
                peer: "127.0.0.1:9101".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![(4, 10)],
        }
    }

    /// Second hop: send dst=10 to sink
    pub fn chain_b() -> Self {
        Self {
            name: "chain-b",
            listen: "127.0.0.1:9001".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "to-sink",
                peer: "127.0.0.1:9101".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![],
        }
    }

    pub fn loop_a() -> Self {
        Self {
            name: "loop-a",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "to-loop-b",
                peer: "127.0.0.1:9001".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![],
        }
    }

    pub fn loop_b() -> Self {
        Self {
            name: "loop-b",
            listen: "127.0.0.1:9001".parse().unwrap(),
            forwards: vec![Forward {
                dst: 10,
                port_id: 1,
                port_name: "to-loop-a",
                peer: "127.0.0.1:9000".parse().unwrap(),
                priority: 1,
            }],
            denies: vec![],
        }
    }

    /// CT / Mockstar style: one dst, three host next hops
    pub fn failover() -> Self {
        Self {
            name: "failover",
            listen: "127.0.0.1:9000".parse().unwrap(),
            forwards: vec![
                Forward {
                    dst: 10,
                    port_id: 1,
                    port_name: "primary",
                    peer: "127.0.0.1:9101".parse().unwrap(),
                    priority: 1,
                },
                Forward {
                    dst: 10,
                    port_id: 2,
                    port_name: "secondary",
                    peer: "127.0.0.1:9102".parse().unwrap(),
                    priority: 2,
                },
                Forward {
                    dst: 10,
                    port_id: 3,
                    port_name: "tertiary",
                    peer: "127.0.0.1:9103".parse().unwrap(),
                    priority: 3,
                },
            ],
            denies: vec![],
        }
    }

    pub fn vip() -> Self {
        Self {
            name: "vip",
            listen: "127.0.0.1:5200".parse().unwrap(),
            forwards: vec![
                Forward {
                    dst: 10,
                    port_id: 1,
                    port_name: "vip-primary",
                    peer: "127.0.0.1:5201".parse().unwrap(),
                    priority: 1,
                },
                Forward {
                    dst: 10,
                    port_id: 2,
                    port_name: "vip-secondary",
                    peer: "127.0.0.1:5202".parse().unwrap(),
                    priority: 2,
                },
                Forward {
                    dst: 10,
                    port_id: 3,
                    port_name: "vip-tertiary",
                    peer: "127.0.0.1:5203".parse().unwrap(),
                    priority: 3,
                },
            ],
            denies: vec![],
        }
    }
}
