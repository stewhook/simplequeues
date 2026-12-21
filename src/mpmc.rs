//! src/mpmc.rs: bounded multi-producer multi-consumer queue
//! (backed by crossbeam-queue's ArrayQueue).
//!
//! Progress guarantee: non-blocking under normal scheduling, but NOT wait-free.
//! A producer preempted mid-push can briefly stall the consumer waiting on that slot.

use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc; // `alloc::sync::Arc` if you go no_std

use crossbeam_queue::ArrayQueue;

pub use crate::error::{Full, PopError};

/// The state every handle shares: the queue plus live-handle counts
/// for disconnect detection.
#[derive(Debug)]
struct Shared<T> {
    queue: ArrayQueue<T>,
    producers: AtomicUsize,
    consumers: AtomicUsize,
}

#[derive(Debug)]
pub struct Producer<T> {
    shared: Arc<Shared<T>>,
}
#[derive(Debug)]
pub struct Consumer<T> {
    shared: Arc<Shared<T>>,
}

/// Create a bounded MPMC queue with room for `capacity` items.
/// Allocates once, here. No allocation after this.
/// Clone the handles to add more producers or consumers.
///
/// # Panics
/// Panics if `capacity` is 0.
pub fn bounded<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let shared = Arc::new(Shared {
        queue: ArrayQueue::new(capacity),
        producers: AtomicUsize::new(1),
        consumers: AtomicUsize::new(1),
    });
    (Producer { shared: Arc::clone(&shared) }, Consumer { shared })
}

impl<T> Producer<T> {
    /// Push an item. If the queue is full, the item is handed back in `Err`.
    pub fn push(&self, item: T) -> Result<(), Full<T>> {
        self.shared.queue.push(item).map_err(Full)
    }

    /// Push items from `iter` until it runs out or the queue fills.
    ///
    /// - `Ok(n)`: the iterator ran out; `n` items were pushed.
    /// - `Err(Full(item))`: the queue filled. `item` had already been taken
    ///   from the iterator but didn't fit; everything after it is still in `iter`.
    ///
    /// Not all-or-nothing: other producers can fill the queue partway through.
    pub fn push_iter<I>(&self, iter: &mut I) -> Result<usize, Full<T>>
    where
        I: Iterator<Item = T>,
    {
        let mut pushed = 0;
        for item in iter {
            self.push(item)?;
            pushed += 1;
        }
        Ok(pushed)
    }

    /// Approximate number of free slots. Other handles can change it immediately.
    pub fn free_slots(&self) -> usize {
        self.shared.queue.capacity().saturating_sub(self.shared.queue.len())
    }

    /// True if every consumer has been dropped.
    pub fn is_abandoned(&self) -> bool {
        self.shared.consumers.load(Ordering::Acquire) == 0
    }
}

impl<T> Consumer<T> {
    pub fn pop(&self) -> Option<T> {
        self.shared.queue.pop()
    }

    /// Like `pop`, but tells you whether the queue is just empty
    /// or empty for good.
    pub fn try_pop(&self) -> Result<T, PopError> {
        if let Some(v) = self.pop() {
            return Ok(v);
        }
        if !self.is_abandoned() {
            return Err(PopError::Empty);
        }
        // Every producer is gone. Their last pushes happened before their
        // drops, which `is_abandoned` just synchronized with, so this final
        // pop sees anything still in the queue.
        self.pop().ok_or(PopError::Disconnected)
    }

    /// Pop up to `max` items, lazily. Only items you actually iterate are
    /// consumed, and each slot is freed as soon as its item is popped.
    pub fn pop_batch(&self, max: usize) -> impl Iterator<Item = T> + '_ {
        let q = &self.shared.queue;
        (0..max).map_while(move |_| q.pop())
    }

    /// Approximate length. Other handles can change it immediately.
    pub fn len(&self) -> usize {
        self.shared.queue.len()
    }
    pub fn is_empty(&self) -> bool {
        self.shared.queue.is_empty()
    }

    /// True if every producer has been dropped.
    pub fn is_abandoned(&self) -> bool {
        self.shared.producers.load(Ordering::Acquire) == 0
    }
}

// Clone is written by hand: #[derive(Clone)] would require `T: Clone`,
// but we're cloning a handle, not items.
impl<T> Clone for Producer<T> {
    fn clone(&self) -> Self {
        self.shared.producers.fetch_add(1, Ordering::Relaxed);
        Producer { shared: Arc::clone(&self.shared) }
    }
}
impl<T> Clone for Consumer<T> {
    fn clone(&self) -> Self {
        self.shared.consumers.fetch_add(1, Ordering::Relaxed);
        Consumer { shared: Arc::clone(&self.shared) }
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.shared.producers.fetch_sub(1, Ordering::Release);
    }
}
impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        self.shared.consumers.fetch_sub(1, Ordering::Release);
    }
}

#[cfg(feature = "async")]
pub use crate::mpmc_async::{AsyncConsumer, AsyncProducer, PopBatch, bounded_async};