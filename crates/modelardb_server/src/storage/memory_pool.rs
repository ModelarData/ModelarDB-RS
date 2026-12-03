/* Copyright 2026 The ModelarDB Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Implementation of a [`MemoryPool`] whose size can be changed while it is in use, so the amount
//! of memory reserved for ingested data can be updated without restarting the server.

use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};

/// [`MemoryPool`] that grants memory until the reserved memory reaches the size of the pool, like
/// DataFusion's `GreedyMemoryPool`, but whose size can be changed while it is in use. If the size
/// is decreased below the reserved memory, [`MemoryPool::try_grow()`] fails until enough memory is
/// freed.
#[derive(Debug)]
pub(super) struct ResizableMemoryPool {
    /// The number of bytes that can be reserved.
    pool_size: AtomicUsize,
    /// The number of bytes that are currently reserved.
    reserved: AtomicUsize,
}

impl ResizableMemoryPool {
    /// Create a new [`ResizableMemoryPool`] that can reserve up to `pool_size` bytes.
    pub(super) fn new(pool_size: usize) -> Self {
        Self {
            pool_size: AtomicUsize::new(pool_size),
            reserved: AtomicUsize::new(0),
        }
    }

    /// Return the number of bytes that can be reserved.
    pub(super) fn pool_size(&self) -> usize {
        self.pool_size.load(Ordering::Relaxed)
    }

    /// Set the number of bytes that can be reserved to `pool_size`. Memory that is already reserved
    /// is not affected.
    pub(super) fn set_pool_size(&self, pool_size: usize) {
        self.pool_size.store(pool_size, Ordering::Relaxed);
    }
}

impl MemoryPool for ResizableMemoryPool {
    /// Return the name of the [`MemoryPool`].
    fn name(&self) -> &str {
        "resizable"
    }

    /// Reserve `additional` bytes for `_reservation` even if it exceeds the size of the pool.
    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        self.reserved.fetch_add(additional, Ordering::Relaxed);
    }

    /// Free `shrink` bytes reserved by `_reservation`.
    fn shrink(&self, _reservation: &MemoryReservation, shrink: usize) {
        self.reserved.fetch_sub(shrink, Ordering::Relaxed);
    }

    /// Reserve `additional` bytes for `reservation` if it does not exceed the size of the pool,
    /// otherwise return [`DataFusionError::ResourcesExhausted`].
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DataFusionResult<()> {
        let pool_size = self.pool_size();

        self.reserved
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                let new_reserved = reserved + additional;
                (new_reserved <= pool_size).then_some(new_reserved)
            })
            .map_err(|reserved| {
                DataFusionError::ResourcesExhausted(format!(
                    "Failed to reserve {additional} bytes for {} as only {} bytes are available.",
                    reservation.consumer().name(),
                    pool_size.saturating_sub(reserved)
                ))
            })?;

        Ok(())
    }

    /// Return the number of bytes that are currently reserved.
    fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Relaxed)
    }

    /// Return the number of bytes that can be reserved.
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.pool_size())
    }
}

impl Display for ResizableMemoryPool {
    /// Write a string-based representation of the [`MemoryPool`] to `f`. Returns `Err` if
    /// `std::write` cannot format the string and write it to `f`.
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{}(reserved: {}, pool_size: {})",
            self.name(),
            self.reserved(),
            self.pool_size()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use datafusion::execution::memory_pool::MemoryConsumer;

    const POOL_SIZE: usize = 1024;

    // Tests for ResizableMemoryPool.
    #[test]
    fn test_try_grow_within_pool_size() {
        let (memory_pool, reservation) = create_memory_pool_and_reservation();

        reservation.try_grow(POOL_SIZE).unwrap();

        assert_eq!(memory_pool.reserved(), POOL_SIZE);
    }

    #[test]
    fn test_try_grow_beyond_pool_size() {
        let (memory_pool, reservation) = create_memory_pool_and_reservation();

        reservation.try_grow(POOL_SIZE).unwrap();
        let result = reservation.try_grow(1);

        assert_eq!(
            result.unwrap_err().to_string(),
            "Resources exhausted: Failed to reserve 1 bytes for test as only 0 bytes are available."
        );
        assert_eq!(memory_pool.reserved(), POOL_SIZE);
    }

    #[test]
    fn test_free_reservation_on_drop() {
        let (memory_pool, reservation) = create_memory_pool_and_reservation();

        reservation.try_grow(POOL_SIZE).unwrap();
        drop(reservation);

        assert_eq!(memory_pool.reserved(), 0);
    }

    #[test]
    fn test_increase_pool_size() {
        let (memory_pool, reservation) = create_memory_pool_and_reservation();

        reservation.try_grow(POOL_SIZE).unwrap();
        memory_pool.set_pool_size(POOL_SIZE * 2);
        reservation.try_grow(POOL_SIZE).unwrap();

        assert_eq!(memory_pool.reserved(), POOL_SIZE * 2);
    }

    #[test]
    fn test_decrease_pool_size_below_reserved() {
        let (memory_pool, reservation) = create_memory_pool_and_reservation();

        reservation.try_grow(POOL_SIZE).unwrap();
        memory_pool.set_pool_size(POOL_SIZE / 2);

        // The reserved memory is kept, but no more memory can be reserved until enough is freed.
        assert!(reservation.try_grow(1).is_err());
        reservation.shrink(POOL_SIZE / 2);
        assert!(reservation.try_grow(1).is_err());
        reservation.shrink(1);
        assert!(reservation.try_grow(1).is_ok());
    }

    /// Create a [`ResizableMemoryPool`] with a size of [`POOL_SIZE`] and a [`MemoryReservation`]
    /// registered with it.
    fn create_memory_pool_and_reservation() -> (Arc<ResizableMemoryPool>, MemoryReservation) {
        let memory_pool = Arc::new(ResizableMemoryPool::new(POOL_SIZE));
        let dyn_memory_pool: Arc<dyn MemoryPool> = memory_pool.clone();
        let reservation = MemoryConsumer::new("test").register(&dyn_memory_pool);

        (memory_pool, reservation)
    }
}
