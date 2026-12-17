//! The SDK limits each State independently across all of its lanes.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use super::protocol::MAX_CALLS;
use crate::{ErrorKind, Result};

#[derive(Clone)]
pub(super) struct Admission {
    account: Arc<Account>,
}

struct Account {
    left: AtomicUsize,
}

pub(crate) struct Permit {
    budget: Admission,
    cost: usize,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            account: Arc::new(Account {
                left: AtomicUsize::new(MAX_CALLS),
            }),
        }
    }
}

impl Admission {
    pub(super) fn available(&self) -> usize {
        self.account.left.load(Ordering::Relaxed)
    }

    pub(super) fn acquire(&self, count: u32) -> Result<Permit> {
        let cost = count as usize;
        debug_assert!(cost > 0);
        self.account
            .left
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(cost)
            })
            .map_err(|_| ErrorKind::Overloaded)?;
        Ok(Permit {
            budget: self.clone(),
            cost,
        })
    }

    fn release(&self, cost: usize) {
        let left = self.account.left.fetch_add(cost, Ordering::Relaxed) + cost;
        debug_assert!(left <= MAX_CALLS);
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.budget.release(self.cost);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_lanes_share_one_weighted_limit() {
        let pool = Admission::default();
        let lane = pool.clone();
        let large = pool.acquire(MAX_CALLS as u32 - 1).unwrap();
        assert!(lane.acquire(2).is_err());
        let last = lane.acquire(1).unwrap();
        assert!(pool.acquire(1).is_err());
        std::thread::spawn(move || drop(large)).join().unwrap();
        assert_eq!(lane.available(), MAX_CALLS - 1);
        drop(last);
        assert_eq!(pool.available(), MAX_CALLS);
    }
}
