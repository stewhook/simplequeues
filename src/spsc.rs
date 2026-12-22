//! Wait-free single-producer, single-consumer queue.
//!
//! One [`Producer`] and one [`Consumer`]. Move each to the thread that uses it.
//! Every method takes `&mut self`. The handles are `Send` when `T: Send` and are
//! not `Sync`.
//!
//! [`bounded`] allocates the ring once. Later push and pop calls do not allocate,
//! do not lock, and do not wait for the other thread. A full push returns the
//! item in [`Full`]. A pop on an empty queue returns `None`.
//!
//! Backed by [`rtrb`](https://docs.rs/rtrb). The wrapper adds [`Full`], batch
//! helpers, and the same names the MPMC queue uses.
//!
//! # Async
//!
//! With the `async` feature, `bounded_async` returns `AsyncProducer` and
//! `AsyncConsumer`. Those types can park a task. The sync types in this module
//! never register a waker, which is what a realtime caller of [`Producer::push`]
//! wants.
//!
//! # Batching
//!
//! [`Producer::push_batch`] pushes every item or none of them.
//! [`Producer::push_batch_partial`] pushes the prefix that fits.
//! [`Consumer::pop_exact`] is the matching read for a fixed frame size.
//! [`Consumer::pop_batch`] yields up to `max` items and leaves the rest queued.
//!
//! A pop iterator publishes freed slots when it is dropped, not when `next`
//! yields. Drop it (or collect it) before the producer needs those slots back.
//!
//! # Closing
//!
//! [`Consumer::is_abandoned`] becomes true after the producer is dropped. Items
//! already queued can still be popped. `None` from [`Consumer::pop`] only means
//! the ring is empty at that instant, so after `is_abandoned` reports true, pop
//! once more:
//!
//! ```
//! let (mut tx, mut rx) = simplequeues::spsc::bounded(4);
//! tx.push(1).unwrap();
//! drop(tx);
//!
//! let mut got = Vec::new();
//! loop {
//!     if let Some(value) = rx.pop() {
//!         got.push(value);
//!         continue;
//!     }
//!     if rx.is_abandoned() {
//!         if let Some(value) = rx.pop() {
//!             got.push(value);
//!             continue;
//!         }
//!         break;
//!     }
//! }
//! assert_eq!(got, [1]);
//! ```
//!
//! [`Producer::is_abandoned`] becomes true after the consumer is dropped. Later
//! pushes still fill the ring. Those items are dropped when this producer is
//! dropped, because nothing remains to pop them.

use crate::error::Full;

/// Sending half of an SPSC queue.
///
/// Create one with [`bounded`]. It is `Send` when `T: Send` and not `Sync`:
/// move it to the producer thread and keep it there.
#[derive(Debug)]
pub struct Producer<T>(rtrb::Producer<T>);

/// Receiving half of an SPSC queue.
///
/// Create one with [`bounded`]. It is `Send` when `T: Send` and not `Sync`:
/// move it to the consumer thread and keep it there.
#[derive(Debug)]
pub struct Consumer<T>(rtrb::Consumer<T>);

/// Create a bounded SPSC queue that can hold `capacity` items.
///
/// Allocation happens here. Push and pop do not allocate afterwards.
///
/// # Panics
///
/// Panics if `capacity > usize::MAX / 2`.
///
/// A capacity of `0` does not panic. The ring can never store an item: every
/// push returns [`Full`], and every pop returns `None`. Use `1` or more.
///
/// ```
/// let (mut tx, mut rx) = simplequeues::spsc::bounded(0);
/// assert!(tx.push(1).is_err());
/// assert_eq!(rx.pop(), None);
/// ```
pub fn bounded<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let (tx, rx) = rtrb::RingBuffer::new(capacity);
    (Producer(tx), Consumer(rx))
}

impl<T> Producer<T> {
    /// Push `item`.
    ///
    /// On success the item is in the ring. If the ring is full, the item comes
    /// back as [`Full`] and the queue is unchanged. The call does not wait.
    ///
    /// ```
    /// use simplequeues::Full;
    ///
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded(1);
    /// tx.push(10).unwrap();
    /// let Full(rejected) = tx.push(20).unwrap_err();
    /// assert_eq!(rejected, 20);
    /// assert_eq!(rx.pop(), Some(10));
    /// ```
    pub fn push(&mut self, item: T) -> Result<(), Full<T>> {
        self.0.push(item).map_err(|rtrb::PushError::Full(v)| Full(v))
    }

    /// Push every item, or push nothing and hand the iterator back.
    ///
    /// `I::IntoIter` must be an [`ExactSizeIterator`] whose `len` is the real
    /// number of items. The items are moved out of that iterator. When fewer
    /// than `len` slots are free, nothing is taken from it and it is returned
    /// inside [`Full`].
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded(2);
    /// let rejected = tx.push_batch([1, 2, 3]).unwrap_err();
    /// assert_eq!(rejected.into_inner().collect::<Vec<_>>(), vec![1, 2, 3]);
    /// assert_eq!(tx.free_slots(), 2);
    ///
    /// tx.push_batch([1, 2]).unwrap();
    /// assert_eq!(rx.pop(), Some(1));
    /// assert_eq!(rx.pop(), Some(2));
    /// ```
    pub fn push_batch<I>(&mut self, items: I) -> Result<(), Full<I::IntoIter>>
    where
        I: IntoIterator<Item = T>,
        I::IntoIter: ExactSizeIterator,
    {
        let mut iter = items.into_iter();
        let n = iter.len();

        match self.0.write_chunk_uninit(n) {
            Ok(chunk) => {
                let written = chunk.fill_from_iter(&mut iter);
                debug_assert_eq!(written, n, "ExactSizeIterator::len() was wrong");
                Ok(())
            }
            // Not enough room. Nothing was consumed from `iter`, so it's
            // returned exactly as it came in.
            Err(_) => Err(Full(iter)),
        }
    }

    /// Push the prefix that fits.
    ///
    /// Returns `Ok(())` when the iterator is exhausted. Returns [`Full`] with
    /// the leftover iterator when the ring fills first. Items already pushed
    /// stay in the ring. This is the method to use when a short write is
    /// acceptable; [`push_batch`](Self::push_batch) is the all-or-nothing one.
    ///
    /// `I::IntoIter` must be an [`ExactSizeIterator`] whose `len` is the real
    /// number of items.
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded(2);
    /// let leftover = tx.push_batch_partial([1, 2, 3, 4]).unwrap_err();
    /// assert_eq!(leftover.into_inner().collect::<Vec<_>>(), vec![3, 4]);
    /// assert_eq!(rx.pop(), Some(1));
    /// assert_eq!(rx.pop(), Some(2));
    /// ```
    pub fn push_batch_partial<I>(&mut self, items: I) -> Result<(), Full<I::IntoIter>>
    where
        I: IntoIterator<Item = T>,
        I::IntoIter: ExactSizeIterator,
    {
        let mut iter = items.into_iter();
        let n = iter.len().min(self.0.slots());

        // Can't fail: we're the only producer, and the consumer can only
        // free slots, never take them. Same reasoning as `pop_batch`.
        let chunk = self.0.write_chunk_uninit(n).expect("n <= free slots");
        chunk.fill_from_iter(&mut iter);

        if iter.len() == 0 { Ok(()) } else { Err(Full(iter)) }
    }

    /// Slots this producer can fill right now.
    ///
    /// The consumer can free more from another thread at any moment.
    pub fn free_slots(&self) -> usize { self.0.slots() }

    /// `true` after the consumer has been dropped.
    ///
    /// Pushes still succeed until the ring is full. Nothing will pop them.
    /// They are dropped when this producer is dropped.
    pub fn is_abandoned(&self) -> bool { self.0.is_abandoned() }
}

impl<T> Consumer<T> {
    /// Pop the next item, or `None` if the ring is empty right now.
    ///
    /// `None` does not mean the producer is gone. Use [`is_abandoned`](Self::is_abandoned)
    /// and pop once more before treating the stream as finished. The module docs
    /// show that loop.
    pub fn pop(&mut self) -> Option<T> { self.0.pop().ok() }

    /// Pop up to `max` items.
    ///
    /// Only items `next` actually yields are removed. The rest stay in the ring
    /// when the iterator is dropped.
    ///
    /// Slots for yielded items become writable again when this iterator is
    /// dropped, not when `next` returns. Collect the batch, or keep the loop
    /// that drains it short, if the producer is waiting on those slots.
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded(8);
    /// tx.push_batch([1, 2, 3, 4]).unwrap();
    /// assert_eq!(rx.pop_batch(2).collect::<Vec<_>>(), vec![1, 2]);
    /// assert_eq!(rx.pop(), Some(3));
    /// ```
    pub fn pop_batch(&mut self, max: usize) -> impl Iterator<Item = T> + '_ {
        let n = self.0.slots().min(max);
        // Can't fail: we're the only consumer, and the producer can only add items.
        self.0.read_chunk(n).expect("n <= available slots").into_iter()
    }

    /// Pop exactly `n` items, or `None` if fewer than `n` are stored.
    ///
    /// On `None` the ring is unchanged. This is the read side of a fixed frame
    /// (an audio block, for example). `n == 0` yields an empty iterator.
    ///
    /// As with [`pop_batch`](Self::pop_batch), yielded slots become free when
    /// the iterator is dropped.
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded(4);
    /// tx.push_batch([1, 2, 3]).unwrap();
    /// assert!(rx.pop_exact(4).is_none());
    /// assert_eq!(rx.pop_exact(3).unwrap().collect::<Vec<_>>(), vec![1, 2, 3]);
    /// ```
    pub fn pop_exact(&mut self, n: usize) -> Option<impl Iterator<Item = T> + '_> {
        self.0.read_chunk(n).ok().map(|chunk| chunk.into_iter())
    }

    /// Items stored right now.
    ///
    /// The producer can push more from another thread at any moment.
    pub fn len(&self) -> usize { self.0.slots() }

    /// `true` when [`len`](Self::len) would be `0`.
    ///
    /// The producer can push immediately afterward.
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// `true` after the producer has been dropped.
    ///
    /// Items already in the ring can still be popped. Pop once more after this
    /// becomes true before deciding that no item will ever arrive. See the
    /// module docs for the loop.
    ///
    /// ```
    /// let (tx, rx) = simplequeues::spsc::bounded::<u8>(2);
    /// assert!(!rx.is_abandoned());
    /// drop(tx);
    /// assert!(rx.is_abandoned());
    /// ```
    pub fn is_abandoned(&self) -> bool { self.0.is_abandoned() }
}

#[cfg(feature = "async")]
pub use crate::spsc_async::{AsyncConsumer, AsyncProducer, PopBatch, bounded_async};
