//! Keeps track of reserved space in the simulated KV cache.

/// Tracks cache capacity and reservations in token slots.
///
/// This only counts slots; it does not allocate model memory.
pub struct KvCache {
    /// The total number of token slots.
    capacity: usize,
    /// Slots reserved for active requests.
    reserved: usize,
}

impl KvCache {
    /// Creates an empty cache budget with the given capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            reserved: 0,
        }
    }

    /// Returns the number of slots that are not reserved.
    pub fn available(&self) -> usize {
        self.capacity - self.reserved
    }

    /// Reserves the requested slots if they fit.
    /// Returns false without changing the budget if there is not enough space.
    pub fn try_reserve(&mut self, tokens: usize) -> bool {
        if tokens > self.available() {
            return false;
        }

        self.reserved += tokens;
        true
    }

    /// Returns reserved slots to the budget.
    ///
    /// # Panics
    /// Panics if more slots are released than are currently reserved.
    pub fn release(&mut self, tokens: usize) {
        assert!(tokens <= self.reserved);
        self.reserved -= tokens;
    }

    /// Returns the total cache capacity.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use super::KvCache;

    #[test]
    fn reservations_cannot_exceed_capacity() {
        let mut cache = KvCache::new(10);

        assert!(cache.try_reserve(6));
        assert_eq!(cache.available(), 4);

        assert!(!cache.try_reserve(5));
        assert_eq!(cache.available(), 4);

        assert!(cache.try_reserve(4));
        assert_eq!(cache.available(), 0);
    }

    #[test]
    fn released_capacity_can_be_reused() {
        let mut cache = KvCache::new(10);

        assert!(cache.try_reserve(10));

        cache.release(6);

        assert_eq!(cache.available(), 6);
        assert!(cache.try_reserve(6));
    }

    #[test]
    #[should_panic]
    fn releasing_more_than_reserved_is_rejected() {
        let mut cache = KvCache::new(10);

        assert!(cache.try_reserve(3));
        cache.release(4);
    }
}
