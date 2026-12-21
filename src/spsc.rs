//! src/spsc.rs: wait-free single-producer single-consumer queue (backed by rtrb).

use crate::error::Full;

#[derive(Debug)]
pub struct Producer<T>(rtrb::Producer<T>);
#[derive(Debug)]
pub struct Consumer<T>(rtrb::Consumer<T>);

/// Create a bounded SPSC queue with room for `capacity` items.
/// Allocates once, here. No allocation after this.
pub fn bounded<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let (tx, rx) = rtrb::RingBuffer::new(capacity);
    (Producer(tx), Consumer(rx))
}

impl<T> Producer<T> {
    /// Push an item. If the queue is full, the item is handed back in `Err`.
    pub fn push(&mut self, item: T) -> Result<(), Full<T>> {
        self.0.push(item).map_err(|rtrb::PushError::Full(v)| Full(v))
    }

    /// All-or-nothing: push every item, or push none and hand the
    /// iterator back untouched.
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

    /// Partial: push as many items as fit. Ok if everything went in,
    /// otherwise Err with the items that didn't fit.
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

    /// Number of slots currently free for writing.
    pub fn free_slots(&self) -> usize { self.0.slots() }

    /// True if the consumer has been dropped.
    pub fn is_abandoned(&self) -> bool { self.0.is_abandoned() }
}

impl<T> Consumer<T> {
    pub fn pop(&mut self) -> Option<T> { self.0.pop().ok() }

    /// Pop up to `max` items. Only items you actually iterate are consumed;
    /// anything left when the iterator is dropped stays in the queue.
    pub fn pop_batch(&mut self, max: usize) -> impl Iterator<Item = T> + '_ {
        let n = self.0.slots().min(max);
        // Can't fail: we're the only consumer, and the producer can only add items.
        self.0.read_chunk(n).expect("n <= available slots").into_iter()
    }

    /// Pop exactly `n` items, or nothing if fewer than `n` are available.
    /// Useful for fixed-size frames (e.g. audio blocks).
    pub fn pop_exact(&mut self, n: usize) -> Option<impl Iterator<Item = T> + '_> {
        self.0.read_chunk(n).ok().map(|chunk| chunk.into_iter())
    }

    pub fn len(&self) -> usize { self.0.slots() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// True if the producer has been dropped.
    pub fn is_abandoned(&self) -> bool { self.0.is_abandoned() }
}

// This must be conditional with the async feature.
pub use crate::spsc_async::{AsyncConsumer, AsyncProducer, bounded_async};