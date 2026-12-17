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

// Keep the exclusive end representable. Alignment then also leaves room
// to advance the last ID in any slot by one stride without wrapping.
pub(super) fn validate_start(start: u64) -> Result<()> {
    if !start.is_multiple_of(ID_ALIGN) || start.checked_add(ID_COUNT).is_none() {
        return Err(invalid("invalid request ID lease"));
    }
    Ok(())
}
