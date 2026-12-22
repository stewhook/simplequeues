//! Bounded multi-producer, multi-consumer queue.
//!
//! Both [`Producer`] and [`Consumer`] are [`Clone`]. Cloning a handle does not
//! require `T: Clone` and does not clone items. Methods take `&self`, so one
//! handle can also be shared by reference. Handles are `Send` and `Sync` when
//! `T: Send`.
//!
//! [`bounded`] allocates the buffer once. Later push and pop calls do not
//! allocate and do not take a lock. They are not wait-free: a producer paused
//! inside [`Producer::push`] can stall a consumer that reaches the slot that
//! producer has claimed, until that producer runs again. A realtime thread
//! should use [`crate::spsc`] instead.
//!
//! Each item is delivered to one consumer, in the order the pushes committed.
//! Concurrent pushes are ordered by whichever push claims its slot first.
//!
//! Backed by [`crossbeam-queue`](https://docs.rs/crossbeam-queue)'s `ArrayQueue`
//! (Vyukov's bounded MPMC queue). This module adds disconnect tracking, [`Full`],
//! [`PopError`], and [`Producer::push_iter`].
//!
//! # Async
//!
//! With the `async` feature, `bounded_async` returns `AsyncProducer` and
//! `AsyncConsumer`. Those types can park a task. The sync types here never
//! register a waker.
//!
//! # Closing
//!
//! [`Consumer::pop`] returning `None` means the queue is empty right now.
//! [`Consumer::try_pop`] is the call that tells "empty for now" from "every
//! producer is gone":
//!
//! ```
//! use simplequeues::PopError;
//!
//! let (tx, rx) = simplequeues::mpmc::bounded(4);
//! tx.push(1).unwrap();
//! drop(tx);
//!
//! let mut got = Vec::new();
//! loop {
//!     match rx.try_pop() {
//!         Ok(value) => got.push(value),
//!         Err(PopError::Empty) => continue,
//!         Err(PopError::Disconnected) => break,
//!         Err(_) => break,
//!     }
//! }
//! assert_eq!(got, [1]);
//! ```
//!
//! The wildcard arm is there because [`PopError`] is non-exhaustive.
//!
//! [`Producer::is_abandoned`] becomes true after every consumer is dropped.
//! Pushes still succeed until the queue is full. Those items are dropped when
//! the last producer is dropped.
//!
//! # Batching
//!
//! [`Producer::push_iter`] pushes until the iterator ends or the queue fills.
//! It is not all-or-nothing: other producers can take the remaining slots
//! midway. [`Consumer::pop_batch`] pops as it iterates, and each popped slot is
//! free for another producer immediately. Unyielded items stay queued.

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

/// Sending half of an MPMC queue.
///
/// Create one with [`bounded`], then [`Clone`] it for more producers. `T` does
/// not have to be `Clone`. `Send` and `Sync` when `T: Send`.
#[derive(Debug)]
pub struct Producer<T> {
    shared: Arc<Shared<T>>,
}

/// Receiving half of an MPMC queue.
///
/// Create one with [`bounded`], then [`Clone`] it for more consumers. Each item
/// is delivered to one consumer. `Send` and `Sync` when `T: Send`.
#[derive(Debug)]
pub struct Consumer<T> {
    shared: Arc<Shared<T>>,
}

/// Create a bounded MPMC queue that can hold `capacity` items.
///
/// Allocation happens here. Push and pop do not allocate afterwards.
/// [`Clone`] either handle to add another producer or consumer.
///
/// # Panics
///
/// Panics if `capacity` is `0`, or if it is too large for the underlying
/// queue's index.
///
/// ```
/// use simplequeues::mpmc;
///
/// let (tx, rx) = mpmc::bounded(8);
/// let tx2 = tx.clone();
/// tx.push("a").unwrap();
/// tx2.push("b").unwrap();
/// assert_eq!(rx.pop(), Some("a"));
/// assert_eq!(rx.pop(), Some("b"));
/// ```
pub fn bounded<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let shared = Arc::new(Shared {
        queue: ArrayQueue::new(capacity),
        producers: AtomicUsize::new(1),
        consumers: AtomicUsize::new(1),
    });
    (Producer { shared: Arc::clone(&shared) }, Consumer { shared })
}

impl<T> Producer<T> {
    /// Push `item` without waiting.
    ///
    /// On success the item is queued. If the queue is full, the item comes back
    /// as [`Full`] and the queue is unchanged. Other producers can fill the
    /// last slot between a [`free_slots`](Self::free_slots) check and this call.
    ///
    /// ```
    /// use simplequeues::Full;
    ///
    /// let (tx, _rx) = simplequeues::mpmc::bounded(1);
    /// tx.push(1).unwrap();
    /// let Full(rejected) = tx.push(2).unwrap_err();
    /// assert_eq!(rejected, 2);
    /// ```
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

    /// Approximate number of free slots.
    ///
    /// Other handles can fill or free slots immediately after this returns.
    /// A positive result does not reserve a slot for the following [`push`](Self::push).
    pub fn free_slots(&self) -> usize {
        self.shared.queue.capacity().saturating_sub(self.shared.queue.len())
    }

    /// `true` when every consumer has been dropped.
    ///
    /// [`push`](Self::push) still succeeds until the queue is full. Those items
    /// are dropped when the last producer is dropped.
    pub fn is_abandoned(&self) -> bool {
        self.shared.consumers.load(Ordering::Acquire) == 0
    }
}

impl<T> Consumer<T> {
    /// Pop the next item, or `None` if the queue is empty right now.
    ///
    /// `None` does not mean the producers are gone. Use [`try_pop`](Self::try_pop)
    /// when the caller has to tell "empty for now" from "empty forever".
    ///
    /// ```
    /// let (tx, rx) = simplequeues::mpmc::bounded(2);
    /// assert_eq!(rx.pop(), None);
    /// tx.push(1).unwrap();
    /// assert_eq!(rx.pop(), Some(1));
    /// ```
    pub fn pop(&self) -> Option<T> {
        self.shared.queue.pop()
    }

    /// [`pop`](Self::pop), plus [`PopError::Empty`] versus [`PopError::Disconnected`].
    ///
    /// When every producer is already gone, this pops once more before returning
    /// [`PopError::Disconnected`]. A producer can push its last item and drop in
    /// the gap after the first empty look, and that second pop is what observes it.
    /// The module docs show a drain loop.
    ///
    /// ```
    /// use simplequeues::PopError;
    ///
    /// let (tx, rx) = simplequeues::mpmc::bounded(2);
    /// assert_eq!(rx.try_pop(), Err(PopError::Empty));
    /// tx.push(1).unwrap();
    /// assert_eq!(rx.try_pop(), Ok(1));
    /// drop(tx);
    /// assert_eq!(rx.try_pop(), Err(PopError::Disconnected));
    /// ```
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

    /// Pop up to `max` items, one per `next` call.
    ///
    /// Items this iterator does not yield stay queued. Each yielded item frees
    /// its slot immediately, so another producer can reuse it during the loop.
    /// That is different from [`crate::spsc::Consumer::pop_batch`], which
    /// publishes freed slots when the iterator is dropped.
    ///
    /// ```
    /// let (tx, rx) = simplequeues::mpmc::bounded(8);
    /// for i in 0..5 {
    ///     tx.push(i).unwrap();
    /// }
    /// assert_eq!(rx.pop_batch(3).collect::<Vec<_>>(), vec![0, 1, 2]);
    /// assert_eq!(rx.len(), 2);
    /// ```
    pub fn pop_batch(&self, max: usize) -> impl Iterator<Item = T> + '_ {
        let q = &self.shared.queue;
        (0..max).map_while(move |_| q.pop())
    }

    /// Approximate number of stored items.
    ///
    /// Other handles can push or pop immediately after this returns.
    pub fn len(&self) -> usize {
        self.shared.queue.len()
    }

    /// Approximate emptiness. Other handles can push immediately afterward.
    pub fn is_empty(&self) -> bool {
        self.shared.queue.is_empty()
    }

    /// `true` when every producer has been dropped.
    ///
    /// Items already queued can still be popped. Prefer [`try_pop`](Self::try_pop)
    /// over `pop` followed by this flag: `try_pop` does the extra pop that
    /// observes a push which landed as the last producer dropped.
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