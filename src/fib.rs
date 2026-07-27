use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FibAction {
    Forward(u8),
    Drop,
}

// Forwarding Information Base
pub struct Fib {
    routes: HashMap<u8, FibAction>,
}

impl Fib {
    pub fn new() -> Self {
        Self {
            routes: HashMap::new(),
        }
    }

    // CP: install or replace a route
    pub fn install(&mut self, dst: u8, action: FibAction) {
        println!("[control] install dst={} -> action={:?}", dst, action);
        self.routes.insert(dst, action);
    }

    // CP: Remove a route
    #[allow(dead_code)]
    pub fn withdraw(&mut self, dst: u8) {
        println!("[control] withdraw dst={}", dst);
        self.routes.remove(&dst);
    }

    // DP: hot-path lookup (read-only)
    pub fn lookup(&self, dst: u8) -> FibAction {
        self.routes.get(&dst).copied().unwrap_or(FibAction::Drop)
    }
}
