#[derive(Debug, Clone)]
pub struct Packet {
    pub src: u8,
    pub dst: u8,
    pub ttl: u8,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub enum ParseError {
    TooShort,
    BadLength,
}

impl Packet {
    pub fn new(src: u8, dst: u8, ttl: u8, payload: impl AsRef<[u8]>) -> Self {
        Self {
            src,
            dst,
            ttl,
            payload: payload.as_ref().to_vec(),
        }
    }

    /// struct -> bytes (for TX)
    pub fn encode(&self) -> Vec<u8> {
        let len = self.payload.len().min(255) as u8;
        let mut bytes = Vec::with_capacity(4 + len as usize);
        bytes.push(self.src);
        bytes.push(self.dst);
        bytes.push(self.ttl);
        bytes.push(len);
        bytes.extend_from_slice(&self.payload[..len as usize]);
        bytes
    }

    /// bytes -> struct (for RX)
    pub fn decode(bytes: &[u8]) -> Result<Self, ParseError> {
        if bytes.len() < 4 {
            return Err(ParseError::TooShort);
        }

        let src = bytes[0];
        let dst = bytes[1];
        let ttl = bytes[2];
        let len = bytes[3] as usize;

        if bytes.len() < 4 + len {
            return Err(ParseError::BadLength);
        }

        let payload = bytes[4..4 + len].to_vec();
        Ok(Self {
            src,
            dst,
            ttl,
            payload,
        })
    }
}
