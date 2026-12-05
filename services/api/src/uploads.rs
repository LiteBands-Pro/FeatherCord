//! Caps concurrent uploads, which bounds the memory their part buffers can hold.
use std::{collections::HashMap, sync::{Arc, Mutex}};

const PER_NODE: usize = 32;
const PER_USER: usize = 2;

#[derive(Clone, Default)]
pub struct UploadSlots(Arc<Mutex<HashMap<i64, usize>>>);

/// Released on drop, including when the request is cancelled.
pub struct Slot {
    slots: UploadSlots,
    user: i64,
}

impl UploadSlots {
    pub fn acquire(&self, user: i64) -> Option<Slot> {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let total: usize = map.values().sum();
        let mine = map.get(&user).copied().unwrap_or(0);
        if total >= PER_NODE || mine >= PER_USER {
            return None;
        }
        map.insert(user, mine + 1);
        Some(Slot { slots: self.clone(), user })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut map = self.slots.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = map.get_mut(&self.user) {
            *n -= 1;
            if *n == 0 {
                map.remove(&self.user);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots_are_bounded_and_returned() {
        let s = UploadSlots::default();
        let a = s.acquire(1);
        let _b = s.acquire(1);
        assert!(s.acquire(1).is_none());
        drop(a);
        assert!(s.acquire(1).is_some());
        let held: Vec<_> = (100..200).filter_map(|u| s.acquire(u)).collect();
        assert_eq!(held.len(), PER_NODE - 1);
    }
}
