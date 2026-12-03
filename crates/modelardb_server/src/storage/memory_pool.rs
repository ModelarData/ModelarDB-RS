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
