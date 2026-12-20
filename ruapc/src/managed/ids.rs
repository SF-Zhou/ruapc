//! The daemon leases disjoint, slot-aligned ranges. The low bits of a full
//! request ID identify the same client slot across all of a client's leases.
use super::protocol::{MAX_CALLS, invalid};
use crate::Result;

pub(crate) const ID_COUNT: u64 = 1 << 32;
pub(crate) const ID_ALIGN: u64 = MAX_CALLS as u64;
const _: () = assert!(ID_ALIGN.is_power_of_two() && ID_ALIGN < ID_COUNT);

pub(super) fn slot(id: u64) -> usize {
    (id % ID_ALIGN) as usize
}

// Zero denotes an absent parent. Keeping the exclusive end representable
// and aligned lets each slot advance its last ID by one stride without wrapping.
pub(super) fn validate_start(start: u64) -> Result<()> {
    if start == 0 || !start.is_multiple_of(ID_ALIGN) || start.checked_add(ID_COUNT).is_none() {
        return Err(invalid("invalid request ID lease"));
    }
    Ok(())
}

// Bound the cost of clients asking for ranges without using them. Only
// the start of each range is retained, at most 512 KiB per connection.
#[cfg(feature = "rdma")]
const MAX_PREVIOUS: usize = 1 << 16;

/// Used only by the daemon's serial ring reader, before admission.
/// A ticket can be published much later than its reservation, even after
/// several renewals. Publication order is guaranteed only within a slot.
#[cfg(feature = "rdma")]
pub(super) struct Issued {
    start: u64,
    previous: Vec<u64>,
    next: Box<[u64]>,
}

#[cfg(feature = "rdma")]
impl Issued {
    pub(super) fn new(start: u64) -> Self {
        debug_assert!(validate_start(start).is_ok());
        Self {
            start,
            previous: Vec::new(),
            next: vec![start; MAX_CALLS].into_boxed_slice(),
        }
    }

    pub(super) fn renew(
        &mut self,
        current: u64,
        allocate: impl FnOnce() -> Result<u64>,
    ) -> Result<u64> {
        if current != self.start {
            return Err(invalid("stale request ID renewal"));
        }
        if self.previous.len() == MAX_PREVIOUS {
            // An old range is unreachable once *every* slot has passed it.
            // Never silently revoke a range containing a delayed ticket.
            let oldest = *self.next.iter().min().unwrap();
            let expired = self
                .previous
                .partition_point(|&base| base + ID_COUNT <= oldest);
            if expired == 0 {
                return Err(invalid("too many outstanding request ID leases"));
            }
            self.previous.drain(..expired);
        }
        let start = allocate()?;
        validate_start(start)?;
        if start < self.start + ID_COUNT {
            return Err(invalid("overlapping request ID lease"));
        }
        self.previous.push(self.start);
        self.start = start;
        Ok(start)
    }

    pub(super) fn accept(&mut self, id: u64) -> Result<()> {
        self.validate(id)?();
        Ok(())
    }

    /// A batch may run out of slots before consuming the next descriptor.
    /// Advance the lease only when we consume that descriptor.
    pub(super) fn validate(&mut self, id: u64) -> Result<impl FnOnce() + '_> {
        // The current range needs no search. Other clients and daemon
        // requests may own arbitrary gaps between our previous ranges.
        let next = &mut self.next[slot(id)];
        if id < *next {
            return Err(invalid("replayed request ID"));
        }
        if id < self.start {
            let count = self.previous.partition_point(|&start| start <= id);
            if count == 0 || id >= self.previous[count - 1] + ID_COUNT {
                return Err(invalid("request ID outside assigned range"));
            }
        } else if id >= self.start + ID_COUNT {
            return Err(invalid("request ID outside assigned range"));
        }
        Ok(move || *next = id + ID_ALIGN)
    }
}

#[cfg(all(test, feature = "rdma"))]
mod tests {
    use super::*;

    #[test]
    fn an_unconsumed_batch_suffix_remains_admissible_exactly_once() {
        let mut ids = Issued::new(ID_ALIGN);
        {
            let _check = ids.validate(ID_ALIGN).unwrap();
        }
        ids.accept(ID_ALIGN).unwrap();
        assert!(ids.validate(ID_ALIGN).is_err());
    }

    #[test]
    fn admissions_are_ordered_per_slot_and_scoped_to_the_issued_range() {
        let start = ID_ALIGN;
        let mut issued = Issued::new(start);
        assert!(issued.accept(0).is_err());
        assert!(issued.accept(start - 1).is_err());
        assert!(issued.accept(start + ID_COUNT).is_err());
        issued.accept(start + 4 * ID_ALIGN).unwrap();
        issued.accept(start + 1).unwrap();
        assert!(issued.accept(start + 4 * ID_ALIGN).is_err());
        assert!(issued.accept(start).is_err());
        issued.accept(start + 5 * ID_ALIGN).unwrap();
        let last = start + ID_COUNT - 1;
        issued.accept(last).unwrap();
        assert!(issued.accept(last).is_err());
        assert!(issued.accept(last - ID_ALIGN).is_err());
    }

    #[test]
    fn gaps_are_rejected_but_unpublished_tickets_survive_multiple_renewals() {
        let first = ID_ALIGN;
        let mut issued = Issued::new(first);
        let second = first + 2 * ID_COUNT;
        let third = second + ID_COUNT;
        assert_eq!(issued.renew(first, || Ok(second)).unwrap(), second);
        assert!(issued.renew(first, || panic!("stale renewal")).is_err());
        assert!(issued.renew(second, || Ok(second + ID_ALIGN)).is_err());
        assert!(issued.renew(second, || Ok(third + 1)).is_err());
        assert_eq!(issued.renew(second, || Ok(third)).unwrap(), third);
        assert!(issued.accept(first + ID_COUNT).is_err());
        assert!(issued.accept(second - 1).is_err());
        issued.accept(third).unwrap();
        issued.accept(second + 1).unwrap();
        issued.accept(first + 2).unwrap();
        assert!(issued.accept(second).is_err());
        assert!(issued.accept(first + 1).is_err());
        issued.accept(third + 1).unwrap();
    }

    #[test]
    fn renewal_at_capacity_requires_every_slot_to_pass_the_oldest_range() {
        let mut current = ID_ALIGN;
        let mut issued = Issued::new(current);
        for _ in 0..MAX_PREVIOUS {
            current = issued.renew(current, || Ok(current + ID_COUNT)).unwrap();
        }
        for i in 1..ID_ALIGN {
            issued.accept(current + i).unwrap();
        }
        assert!(issued.renew(current, || panic!("over capacity")).is_err());
        issued.accept(ID_ALIGN).unwrap();
        issued.accept(current).unwrap();
        issued.renew(current, || Ok(current + ID_COUNT)).unwrap();
        assert_eq!(issued.previous, [current]);
        assert!(issued.accept(ID_ALIGN + ID_COUNT).is_err());
        issued.accept(current + ID_ALIGN).unwrap();
    }
}
