#[derive(Debug, Default)]
pub struct Counters {
    pub received: u64,
    pub forwarded: u64,
    pub dropped: u64,
    pub denied: u64,
    pub parse_errors: u64,
    pub expired: u64,
}

impl Counters {
    pub fn new() -> Self {
        Self::default()
    }
}
