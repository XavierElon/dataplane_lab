use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FibAction {
    Forward(u8),
    Drop,
}

/// One candidate next hop (primary/secondary/tertiary)
#[derive(Debug, Clone)]
pub struct NextHop {
    pub port_id: u8,
    /// Lower = preferred. 1 = primary, 2 = secondary, 3 = tertiary
    pub priority: u8,
    pub healthy: bool,
}

impl NextHop {
    pub fn new(port_id: u8, priority: u8) -> Self {
        Self {
            port_id,
            priority,
            healthy: true,
        }
    }
}

// Forwarding Information Base
pub struct Fib {
    /// dst → ordered next-hop list (primary/secondary/tertiary)
    routes: HashMap<u8, Vec<NextHop>>,
}

impl Fib {
    pub fn new() -> Self {
        Self {
            routes: HashMap::new(),
        }
    }

    /// Control plane: install/replace the full path for a destination.
    pub fn install_path(&mut self, dst: u8, mut hops: Vec<NextHop>) {
        hops.sort_by_key(|h| h.priority);
        println!("[control] install dst={dst} -> {hops:?}");
        self.routes.insert(dst, hops);
    }

    /// Convenience for solo/chain/loop (one next hop).
    pub fn install_single(&mut self, dst: u8, port_id: u8) {
        self.install_path(dst, vec![NextHop::new(port_id, 1)]);
    }

    pub fn withdraw(&mut self, dst: u8) {
        println!("[control] withdraw dst={dst}");
        self.routes.remove(&dst);
    }

    /// Data plane: pick best healthy next hop.
    pub fn lookup(&self, dst: u8) -> FibAction {
        let Some(hops) = self.routes.get(&dst) else {
            return FibAction::Drop;
        };

        for hop in hops {
            if hop.healthy {
                return FibAction::Forward(hop.port_id);
            }
        }

        FibAction::Drop
    }

    /// Control plane: mark a port up/down everywhere it appears.
    pub fn set_port_health(&mut self, port_id: u8, healthy: bool) {
        for hops in self.routes.values_mut() {
            for hop in hops.iter_mut() {
                if hop.port_id == port_id {
                    hop.healthy = healthy;
                    println!(
                        "[control] port {port_id} -> {}",
                        if healthy { "UP" } else { "DOWN" }
                    );
                }
            }
        }
    }

    pub fn is_port_healthy(&self, port_id: u8) -> bool {
        self.routes
            .values()
            .flatten()
            .any(|hop| hop.port_id == port_id && hop.healthy)
    }

    pub fn status_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        for (dst, hops) in &self.routes {
            for hop in hops {
                lines.push(format!(
                    "dst={dst} -> port={} pri={} healthy={}",
                    hop.port_id, hop.priority, hop.healthy
                ));
            }
        }
        lines.sort();
        lines
    }
}
