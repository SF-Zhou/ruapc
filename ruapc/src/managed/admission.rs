//! Weighted admission never waits. A daemon counts each process once across
//! its SDK States and lanes. The SDK itself limits each State independently.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
#[cfg(feature = "rdma")]
use std::{
    collections::BTreeMap,
    sync::{Mutex, Weak, atomic::AtomicBool},
    time::{Duration, Instant},
};

use super::protocol::MAX_CALLS;
#[cfg(feature = "rdma")]
use super::protocol::ProcessNonce;
use crate::{ErrorKind, Result};

#[derive(Clone)]
pub(super) struct Admission {
    account: Arc<Account>,
    // The daemon observes each SDK State separately. Its diagnostic counter
    // never grants permits and is absent on the SDK side.
    #[cfg(feature = "rdma")]
    observed: Option<Arc<AtomicUsize>>,
}

struct Account {
    left: AtomicUsize,
    #[cfg(feature = "rdma")]
    shared: Option<Arc<Shared>>,
    #[cfg(feature = "rdma")]
    key: ProcessNonce,
    #[cfg(feature = "rdma")]
    id: u64,
}

#[cfg(feature = "rdma")]
pub(super) struct Shared {
    left: AtomicUsize,
    active: AtomicUsize,
    contended: AtomicBool,
    demand: Mutex<Option<Demand>>,
    devices: Box<[super::scheduler::Device]>,
    accounts: Mutex<BTreeMap<ProcessNonce, Weak<Account>>>,
}

/// A new client can arrive after a busy peer has borrowed every slot. Keep
/// its demand visible briefly even when its rejected call drops the client's
/// last permit. This holds no calls or buffers and never retries an RPC.
#[cfg(feature = "rdma")]
struct Demand {
    client: u64,
    cost: usize,
    share: usize,
    expires: Instant,
}

#[cfg(feature = "rdma")]
impl Shared {
    pub(super) fn new(devices: usize) -> Arc<Self> {
        Arc::new(Self {
            devices: (0..devices).map(|_| Default::default()).collect(),
            accounts: Mutex::default(),
            left: AtomicUsize::new(MAX_CALLS),
            active: AtomicUsize::new(0),
            contended: AtomicBool::new(false),
            demand: Mutex::new(None),
        })
    }

    // The registry is touched only on handshake and final release. A late
    // permit keeps its original account alive after the IPC lane closes.
    pub(super) fn for_process(self: &Arc<Self>, key: ProcessNonce) -> Admission {
        let mut accounts = self.accounts.lock().unwrap();
        let account = accounts
            .get(&key)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let account = Arc::new(Account {
                    left: AtomicUsize::new(MAX_CALLS),
                    shared: Some(self.clone()),
                    key,
                    id: crate::task::next_conn_id(),
                });
                accounts.insert(key, Arc::downgrade(&account));
                account
            });
        Admission {
            account,
            observed: None,
        }
    }

    #[cfg(test)]
    pub(super) fn client(self: &Arc<Self>) -> Admission {
        self.for_process(u128::from(crate::task::next_conn_id()).to_le_bytes())
    }

    fn charge(&self, client: u64, cost: usize, used: usize, progress: bool) -> bool {
        // Let any client borrow idle capacity. Only protect the final 1/16
        // under contention. A below-share client may start a large transfer
        // even if that transfer alone crosses its share.
        const RESERVE: usize = MAX_CALLS / 16;
        let share = || MAX_CALLS.div_ceil(self.active.load(Ordering::Relaxed).max(1));
        let take = |protected| {
            self.left
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    let next = left.checked_sub(cost)?;
                    if next < protected || (next < RESERVE && !progress && used >= share()) {
                        return None;
                    }
                    Some(next)
                })
        };
        // No clock, lock or per-client scan in normal operation. Nested
        // work needed to complete a parent never waits for another client.
        if progress || !self.contended.load(Ordering::Relaxed) {
            match take(0) {
                Ok(_) => return true,
                Err(left) if progress || left >= cost => return false,
                Err(_) => {}
            }
        }

        // Only an actual shortage opens a turn. Protect at most one legal
        // request for one account. Repeated failures cannot extend the turn.
        // The hint is advisory: racing fast-path calls still have to win the
        // same atomic subtraction as every call here.
        const TURN: Duration = Duration::from_millis(2);
        let max_cost = super::protocol::request_slots(
            usize::try_from(ruapc_wire::MAX_BODY_BYTES).unwrap_or(usize::MAX),
        ) as usize;
        let mut demand = self.demand.lock().unwrap();
        let now = Instant::now();
        if demand.as_ref().is_some_and(|d| now >= d.expires) {
            *demand = None;
        }
        let own = demand.as_ref().is_some_and(|d| d.client == client);
        // Save the share at rejection because the denied client might
        // have no remaining permits. Only borrowers yield, so a third
        // client below its share can still issue a small call.
        let protected = demand
            .as_ref()
            .filter(|d| !own && used >= d.share)
            .map_or(0, |d| d.cost);
        let result = take(protected);
        match result {
            Ok(_) if own => *demand = None,
            Err(left) if left < cost && demand.is_none() && cost <= max_cost => {
                let share = share().min(MAX_CALLS / 2);
                if used < share {
                    *demand = Some(Demand {
                        client,
                        cost,
                        share,
                        expires: now + TURN,
                    });
                }
            }
            _ => {}
        }
        self.contended.store(demand.is_some(), Ordering::Relaxed);
        result.is_ok()
    }
}

#[cfg(feature = "rdma")]
impl Drop for Account {
    fn drop(&mut self) {
        let Some(shared) = &self.shared else { return };
        // A concurrent handshake may have installed a replacement after
        // the final strong reference expired but before this destructor.
        let mut accounts = shared.accounts.lock().unwrap();
        if accounts
            .get(&self.key)
            .is_some_and(|a| std::ptr::eq(a.as_ptr(), self))
        {
            accounts.remove(&self.key);
        }
        drop(accounts);
        if shared.contended.load(Ordering::Relaxed) {
            let mut demand = shared.demand.lock().unwrap();
            if demand.as_ref().is_some_and(|d| d.client == self.id) {
                *demand = None;
                shared.contended.store(false, Ordering::Relaxed);
            }
        }
    }
}

/// An SDK request keeps its manager borrowed until the exchange ends.
pub(super) struct BorrowedPermit<'a> {
    budget: &'a Admission,
    cost: usize,
}

/// The daemon can transfer an accepted call to the completion table.
#[cfg(any(feature = "rdma", test))]
pub(crate) struct Permit {
    budget: Admission,
    cost: usize,
    #[cfg(feature = "rdma")]
    pub(crate) dispatch: Option<Box<super::Reservation>>,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            account: Arc::new(Account {
                left: AtomicUsize::new(MAX_CALLS),
                #[cfg(feature = "rdma")]
                shared: None,
                #[cfg(feature = "rdma")]
                key: Default::default(),
                #[cfg(feature = "rdma")]
                id: 0,
            }),
            #[cfg(feature = "rdma")]
            observed: None,
        }
    }
}

impl Admission {
    #[cfg(feature = "rdma")]
    pub(super) fn id(&self) -> u64 {
        self.account.id
    }

    #[cfg(feature = "rdma")]
    pub(super) fn device(&self, index: usize) -> Option<(&super::scheduler::Device, u64)> {
        Some((
            &self.account.shared.as_ref()?.devices[index],
            self.account.id,
        ))
    }

    #[cfg(feature = "rdma")]
    pub(super) fn observe(&mut self) -> Arc<AtomicUsize> {
        self.observed.get_or_insert_with(Default::default).clone()
    }

    pub(super) fn available(&self) -> usize {
        self.account.left.load(Ordering::Relaxed)
    }

    pub(super) fn acquire_borrowed(&self, count: u32) -> Result<BorrowedPermit<'_>> {
        Ok(BorrowedPermit {
            budget: self,
            cost: self.charge(count, false)?,
        })
    }

    #[cfg(any(feature = "rdma", test))]
    pub(super) fn acquire(&self, count: u32) -> Result<Permit> {
        self.reserve(count, false)
    }

    /// Reverse and nested transfers may be needed to finish work that
    /// already owns capacity. They still pay the full cost at both levels.
    #[cfg(feature = "rdma")]
    pub(super) fn progress(&self, count: u32) -> Result<Permit> {
        self.reserve(count, true)
    }

    #[cfg(any(feature = "rdma", test))]
    fn reserve(&self, count: u32, progress: bool) -> Result<Permit> {
        let cost = self.charge(count, progress)?;
        Ok(Permit {
            budget: self.clone(),
            #[cfg(feature = "rdma")]
            dispatch: None,
            cost,
        })
    }

    fn charge(&self, count: u32, _progress: bool) -> Result<usize> {
        let cost = count as usize;
        debug_assert!(cost > 0);
        // Only the successful subtractions grant capacity. The active
        // client estimate is advisory and never grants memory access.
        let _before = self
            .account
            .left
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(cost)
            })
            .map_err(|_| ErrorKind::Overloaded)?;
        #[cfg(feature = "rdma")]
        if let Some(shared) = &self.account.shared {
            if _before == MAX_CALLS {
                shared.active.fetch_add(1, Ordering::Relaxed);
            }
            if !shared.charge(self.id(), cost, MAX_CALLS - _before, _progress) {
                self.release_account(cost);
                return Err(ErrorKind::Overloaded.into());
            }
        }
        #[cfg(feature = "rdma")]
        if let Some(used) = &self.observed {
            used.fetch_add(cost, Ordering::Relaxed);
        }
        Ok(cost)
    }

    fn release_account(&self, cost: usize) {
        let left = self.account.left.fetch_add(cost, Ordering::Relaxed) + cost;
        debug_assert!(left <= MAX_CALLS);
        #[cfg(feature = "rdma")]
        if left == MAX_CALLS
            && let Some(shared) = &self.account.shared
        {
            shared.active.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn refund(&self, cost: usize) {
        #[cfg(feature = "rdma")]
        if let Some(shared) = &self.account.shared {
            let old = shared.left.fetch_add(cost, Ordering::Relaxed);
            debug_assert!(old + cost <= MAX_CALLS);
        }
        #[cfg(feature = "rdma")]
        if let Some(used) = &self.observed {
            used.fetch_sub(cost, Ordering::Relaxed);
        }
        self.release_account(cost);
    }
}

impl Drop for BorrowedPermit<'_> {
    fn drop(&mut self) {
        self.budget.refund(self.cost);
    }
}

#[cfg(any(feature = "rdma", test))]
impl Drop for Permit {
    fn drop(&mut self) {
        self.budget.refund(self.cost);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_permits_share_the_limit_without_cloning_the_account() {
        let pool = Admission::default();
        let borrowed = pool.acquire_borrowed(3).unwrap();
        assert_eq!(Arc::strong_count(&pool.account), 1);
        let owned = pool.acquire(MAX_CALLS as u32 - 3).unwrap();
        assert!(pool.acquire_borrowed(1).is_err());
        assert_eq!(pool.available(), 0);
        drop(borrowed);
        assert_eq!(pool.available(), 3);
        drop(owned);
        assert_eq!(pool.available(), MAX_CALLS);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn denied_borrowed_permit_refunds_only_the_local_charge() {
        let shared = Shared::new(0);
        let held = shared.client().acquire(MAX_CALLS as u32).unwrap();
        let mut client = shared.client();
        let used = client.observe();
        assert!(client.acquire_borrowed(1).is_err());
        assert_eq!(client.available(), MAX_CALLS);
        assert_eq!(shared.left.load(Ordering::Relaxed), 0);
        assert_eq!(shared.active.load(Ordering::Relaxed), 1);
        assert_eq!(used.load(Ordering::Relaxed), 0);
        drop(held);
        let borrowed = client.acquire_borrowed(2).unwrap();
        assert_eq!(used.load(Ordering::Relaxed), 2);
        drop(borrowed);
        assert_eq!(used.load(Ordering::Relaxed), 0);
        assert_eq!(shared.left.load(Ordering::Relaxed), MAX_CALLS);
        assert_eq!(shared.active.load(Ordering::Relaxed), 0);
    }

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

    #[cfg(feature = "rdma")]
    #[test]
    fn states_share_process_slots_and_dispatch_identity_but_keep_separate_counts() {
        let shared = Shared::new(1);
        let mut first = shared.for_process([1; 16]);
        let mut second = shared.for_process([1; 16]);
        let other = shared.for_process([2; 16]);
        let first_used = first.observe();
        let second_used = second.observe();
        assert_eq!(first.device(0).unwrap().1, second.device(0).unwrap().1);
        assert_ne!(first.id(), other.id());
        let a = first.acquire(MAX_CALLS as u32 - 12).unwrap();
        let b = second.acquire(10).unwrap();
        assert_eq!(shared.active.load(Ordering::Relaxed), 1);
        let c = other.acquire(1).unwrap();
        assert_eq!(shared.active.load(Ordering::Relaxed), 2);
        // A fresh State in the same process cannot bypass the soft reserve.
        assert!(shared.for_process([1; 16]).acquire(1).is_err());
        assert_eq!(first_used.load(Ordering::Relaxed), MAX_CALLS - 12);
        assert_eq!(second_used.load(Ordering::Relaxed), 10);
        let old = first.id();
        drop((first, second, a));
        assert_eq!(first_used.load(Ordering::Relaxed), 0);
        assert_eq!(shared.for_process([1; 16]).id(), old);
        drop((b, c, other));
        assert_eq!(second_used.load(Ordering::Relaxed), 0);
        assert!(shared.accounts.lock().unwrap().is_empty());
        assert_ne!(shared.for_process([1; 16]).id(), old);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn final_disconnect_returns_a_denied_process_turn() {
        let shared = Shared::new(0);
        let hot = shared.client();
        let cold = shared.for_process([9; 16]);
        let sibling = shared.for_process([9; 16]);
        let held = hot.acquire(MAX_CALLS as u32).unwrap();
        assert!(cold.acquire(16).is_err());
        drop(cold);
        assert!(shared.contended.load(Ordering::Relaxed));
        drop(sibling);
        assert!(!shared.contended.load(Ordering::Relaxed));
        assert!(shared.demand.lock().unwrap().is_none());
        drop(held);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn a_denied_client_can_reclaim_the_next_freed_credits_across_lanes() {
        let shared = Shared::new(1);
        let hot = shared.client();
        let cold = shared.client();
        let other_lane = cold.clone();
        let base = hot.acquire(MAX_CALLS as u32 - 1024).unwrap();
        let burst = hot.acquire(1023).unwrap();
        let last = hot.acquire(1).unwrap();
        assert!(cold.acquire(1024).is_err());
        assert_eq!(shared.active.load(Ordering::Relaxed), 1);
        // Pin this turn for the test. Descheduling cannot make it expire.
        let end = Instant::now() + Duration::from_secs(60);
        shared.demand.lock().unwrap().as_mut().unwrap().expires = end;
        drop(last);
        for _ in 0..32 {
            assert!(hot.acquire(1).is_err());
            assert!(other_lane.acquire(1024).is_err());
        }
        assert_eq!(shared.demand.lock().unwrap().as_ref().unwrap().expires, end);
        let tiny = shared.client();
        drop(tiny.acquire(1).unwrap());
        assert!(hot.acquire(1).is_err());
        let nested = hot.progress(1).unwrap();
        assert!(other_lane.progress(1).is_err());
        drop((nested, burst));
        assert!(hot.acquire(1).is_err());
        let grant = other_lane.acquire(1024).unwrap();
        assert!(!shared.contended.load(Ordering::Relaxed));
        assert_eq!(shared.left.load(Ordering::Relaxed), 0);
        drop((base, grant));
        assert_eq!(shared.left.load(Ordering::Relaxed), MAX_CALLS);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn unused_turn_expires_and_all_capacity_is_lendable_again() {
        let shared = Shared::new(1);
        let hot = shared.client();
        let retired = shared.client();
        let base = hot.acquire(MAX_CALLS as u32 - 1).unwrap();
        let last = hot.acquire(1).unwrap();
        assert!(retired.acquire(1).is_err());
        drop(last);
        shared.demand.lock().unwrap().as_mut().unwrap().expires = Instant::now();
        let last = hot.acquire(1).unwrap();
        assert!(!shared.contended.load(Ordering::Relaxed));
        drop((base, last));

        // Saturation alone must not penalize four clients at their shares.
        let peers = [hot, shared.client(), shared.client(), shared.client()];
        let holds: Vec<_> = peers
            .iter()
            .map(|account| account.acquire((MAX_CALLS / 4) as u32).unwrap())
            .collect();
        assert_eq!(shared.left.load(Ordering::Relaxed), 0);
        assert!(peers[0].acquire(1).is_err());
        assert!(!shared.contended.load(Ordering::Relaxed));
        drop(holds);
        assert_eq!(shared.active.load(Ordering::Relaxed), 0);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn busy_lanes_share_one_account_and_idle_clients_lend_capacity() {
        let pool = Shared::new(1);
        let hot = pool.client();
        let lane = hot.clone();
        let small = pool.client();
        let large = hot.acquire(MAX_CALLS as u32 - 2).unwrap();
        let other = small.acquire(1).unwrap();
        assert!(lane.acquire(1).is_err());
        assert_eq!(hot.available(), 2);
        let last = small.acquire(1).unwrap();
        assert!(hot.progress(1).is_err());
        drop(last);
        drop(lane.progress(1).unwrap());
        drop(other);
        let borrowed = lane.acquire(2).unwrap();
        assert!(small.acquire(1).is_err());
        assert_eq!(small.available(), MAX_CALLS);
        assert_eq!(pool.active.load(Ordering::Relaxed), 1);
        drop((large, borrowed));
        assert_eq!(pool.active.load(Ordering::Relaxed), 0);
        assert_eq!(pool.left.load(Ordering::Relaxed), MAX_CALLS);
    }
}
