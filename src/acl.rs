#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclVerdict {
    Allow,
    Deny,
}

pub struct Acl {
    /// First match wins. (src, dst) -> verdict
    rules: Vec<(u8, u8, AclVerdict)>,
    default: AclVerdict,
}

impl Acl {
    pub fn new(default: AclVerdict) -> Self {
        Self {
            rules: Vec::new(),
            default,
        }
    }

    pub fn add_rule(&mut self, src: u8, dst: u8, verdict: AclVerdict) {
        println!("[control] ac {src}->{dst} = {verdict:?}");
        self.rules.push((src, dst, verdict));
    }

    pub fn check(&self, src: u8, dst: u8) -> AclVerdict {
        for (rule_src, rule_dst, verdict) in &self.rules {
            if *rule_src == src && *rule_dst == dst {
                return *verdict;
            }
        }
        self.default
    }
}
