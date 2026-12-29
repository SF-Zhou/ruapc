use std::{
    any::{Any, TypeId},
    sync::Arc,
};

use smallvec::SmallVec;

type Value = Arc<dyn Any + Send + Sync>;

// Keep the first entry in the same allocation as the shared mapping.
type Entries = SmallVec<[(TypeId, Value); 1]>;

/// Local data shared by middleware and the handler of one RPC.
///
/// There is one entry per concrete type. Use newtypes for distinct roles.
/// Values never travel on the wire. Cloning takes a snapshot of the mapping
/// and shares the stored objects, without requiring `T: Clone`.
#[derive(Clone, Default)]
pub struct Extensions {
    entries: Option<Arc<Entries>>,
}

impl Extensions {
    /// Create an empty set without allocating.
    #[must_use]
    pub const fn new() -> Self {
        Self { entries: None }
    }

    /// Insert a value, replacing any previous value of this type.
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        let id = TypeId::of::<T>();
        let value: Value = Arc::new(value);
        let Some(entries) = &mut self.entries else {
            self.entries = Some(Arc::new(Entries::from_buf([(id, value)])));
            return;
        };
        let entries = Arc::make_mut(entries);
        if let Some((_, slot)) = entries.iter_mut().find(|(key, _)| *key == id) {
            *slot = value;
        } else {
            entries.push((id, value));
        }
    }

    /// Borrow a value for as long as the mapping is borrowed.
    #[must_use]
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        let (_, value) = self
            .entries
            .as_ref()?
            .iter()
            .find(|(key, _)| *key == TypeId::of::<T>())?;
        value.downcast_ref()
    }

    /// Whether a value of this type has been inserted.
    #[must_use]
    pub fn contains<T: Send + Sync + 'static>(&self) -> bool {
        self.get::<T>().is_some()
    }

    /// Remove a value and return whether it was present.
    pub fn remove<T: Send + Sync + 'static>(&mut self) -> bool {
        let Some(entries) = &mut self.entries else {
            return false;
        };
        let Some(index) = entries
            .iter()
            .position(|(key, _)| *key == TypeId::of::<T>())
        else {
            return false;
        };
        if entries.len() == 1 {
            self.entries = None;
        } else {
            Arc::make_mut(entries).swap_remove(index);
        }
        true
    }

    /// Number of types stored in this mapping.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.as_ref().map_or(0, |entries| entries.len())
    }

    /// Whether the mapping contains no values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_entry_stays_inline_across_snapshots() {
        let mut ext = Extensions::new();
        ext.insert(1_u32);
        assert!(!ext.entries.as_ref().unwrap().spilled());
        let snapshot = ext.clone();
        ext.insert(2_u32);
        assert!(!ext.entries.as_ref().unwrap().spilled());
        ext.insert(true);
        assert_eq!(ext.get::<u32>(), Some(&2));
        assert_eq!(snapshot.get::<u32>(), Some(&1));
        assert!(!snapshot.contains::<bool>());
        assert!(!snapshot.entries.as_ref().unwrap().spilled());
    }

    #[test]
    fn clones_share_objects_but_keep_independent_mappings() {
        struct Id(u32);
        assert_eq!(size_of::<Extensions>(), size_of::<usize>());
        let mut ext = Extensions::new();
        assert!(ext.is_empty());
        assert!(!ext.remove::<Id>());
        ext.insert(Id(1));
        ext.insert(2_u32);
        let snapshot = ext.clone();
        assert!(std::ptr::eq(
            ext.get::<Id>().unwrap(),
            snapshot.get::<Id>().unwrap()
        ));
        ext.insert(Id(3));
        assert_eq!(ext.len(), 2);
        assert_eq!(ext.get::<Id>().unwrap().0, 3);
        assert!(ext.remove::<Id>());
        assert!(!ext.contains::<Id>());
        assert!(ext.remove::<u32>());
        assert!(ext.is_empty());
        assert_eq!(snapshot.get::<Id>().unwrap().0, 1);
        assert_eq!(snapshot.get::<u32>(), Some(&2));
    }
}
