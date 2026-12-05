//! 41 bits of milliseconds, 10 bits of node id, 12 bits of sequence.
use relay_protocol::Id;
use std::{
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

/// 2026-01-01T00:00:00Z
pub const EPOCH_MS: i64 = 1_767_225_600_000;

pub struct Snowflake {
    node: i64,
    /// (last timestamp, sequence)
    state: Mutex<(i64, i64)>,
}

impl Snowflake {
    pub fn new(node: u16) -> Self {
        Self { node: i64::from(node & 0x3ff), state: Mutex::new((0, 0)) }
    }

    pub fn next_id(&self) -> Id {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64)
            - EPOCH_MS;
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Never go backwards: a clock step or a full sequence borrows from the next millisecond.
        if now > s.0 {
            *s = (now, 0);
        } else {
            s.1 += 1;
            if s.1 > 0xfff {
                *s = (s.0 + 1, 0);
            }
        }
        Id((s.0 << 22) | (self.node << 12) | s.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_strictly_increasing() {
        let g = Snowflake::new(7);
        let mut last = 0;
        for _ in 0..20_000 {
            let id = g.next_id().0;
            assert!(id > last);
            last = id;
        }
    }
}
