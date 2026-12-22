//! Async wait-free SPSC queue.
//!
//! Public behavior is documented on [`AsyncProducer`], [`AsyncConsumer`], and
//! [`bounded_async`]. This module is private; those items are re-exported from
//! [`crate::spsc`].
//!
//! # Invariants
//!
//! 1. Take (or observe space), then register the waker, then take again, and
//!    only then return `Pending`. A push or drop in the gap has to be visible
//!    to the second check.
//! 2. `Drop` stores `producer_alive` / `consumer_alive` with `Release` and only
//!    then wakes the peer. The waiter `Acquire`-loads that flag and takes one
//!    more time, so items pushed before the drop are still visible.
//! 3. Do not call `rtrb`'s `is_abandoned` from these `Drop` impls. The inner
//!    `rtrb` handle is dropped after `Drop::drop` returns, so `is_abandoned`
//!    is still false during the wake. The flags above are the signal the peer
//!    reads.
//! 4. [`PopBatch`] drops `chunk` before `wake` (field order). The rtrb iterator
//!    publishes the new read index on drop; the wake must run after that.
//! 5. There is one producer waker and one consumer waker (`AtomicWaker`). The
//!    `&mut self` methods are what keep it that way. Fast-path push and pop
//!    must not allocate. Waking may run executor code.

use std::{sync::{Arc, atomic::{AtomicBool, Ordering::{Acquire, Release}}}, task::{Context, Poll}};

use atomic_waker::AtomicWaker;

use crate::{Closed, Full, PopError};

struct Signals {
    not_empty: AtomicWaker,
    not_full: AtomicWaker,
    producer_alive: AtomicBool,
    consumer_alive: AtomicBool,
}

/// Sending half of an async SPSC queue.
///
/// Create one with [`bounded_async`]. Move it to the producer task. It is not
/// [`Clone`]: a second producer would be a second writer on a single-producer
/// ring. It is `Send` when `T: Send` and not `Sync`.
///
/// [`push`](Self::push) never waits. [`send`](Self::send) waits for a free slot.
/// `push` wakes a parked consumer. That wake runs executor code, so a realtime
/// thread should use [`crate::spsc::Producer`] instead of this type.
///
/// # Which method to use
///
/// | You want to... | Use |
/// | --- | --- |
/// | fail immediately when the ring is full | [`push`](Self::push) or [`push_batch`](Self::push_batch) |
/// | sleep until the item is queued | [`send`](Self::send) |
/// | sleep until there is room, and keep the item if the task is cancelled | [`wait_for_space`](Self::wait_for_space), then [`push`](Self::push) |
pub struct AsyncProducer<T> {
    inner: rtrb::Producer<T>,
    signals: Arc<Signals>
}

/// Receiving half of an async SPSC queue.
///
/// Create one with [`bounded_async`]. Move it to the consumer task. It is not
/// [`Clone`]. It is `Send` when `T: Send`, not `Sync`, and [`Unpin`].
///
/// `recv` and `ready` are the methods to put in `select!`. Both are cancel-safe.
///
/// # Which method to use
///
/// | You want to... | Use |
/// | --- | --- |
/// | wait for one item | [`recv`](Self::recv) |
/// | wait, then take a burst | [`ready`](Self::ready) and [`pop_batch`](Self::pop_batch) |
/// | take an item only if it is already there | [`pop`](Self::pop) or [`try_pop`](Self::try_pop) |
/// | use the queue as a [`Stream`](futures_core::Stream) | `StreamExt::next` from the `futures` crate |
pub struct AsyncConsumer<T> {
    inner: rtrb::Consumer<T>,
    signals: Arc<Signals>
}

/// Wakes a producer waiting for space. Dropped after the read iterator, so
/// consumed slots are already committed when the wake runs.
struct WakeNotFull<'a> {
    signals: &'a Signals,
    popped: bool,
}

impl Drop for WakeNotFull<'_> {
    fn drop(&mut self) {
        if self.popped {
            self.signals.not_full.wake();
        }
    }
}

/// Items from [`AsyncConsumer::pop_batch`].
///
/// Yields at most the `max` passed to `pop_batch`, and at most the items that
/// were stored when the batch was created. Items `next` does not yield stay in
/// the ring.
///
/// Yielded slots become writable, and a producer parked in `send` is woken,
/// when this iterator is dropped. Collect the batch, or finish the loop, before
/// that producer needs the space.
pub struct PopBatch<'a, T> {
    // Field order matters: `chunk` drops first and commits consumed slots,
    // then `wake` notifies a producer waiting for space.
    chunk: rtrb::chunks::ReadChunkIntoIter<'a, T>,
    wake: WakeNotFull<'a>,
}

impl<T> Iterator for PopBatch<'_, T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        let v = self.chunk.next()?;
        self.wake.popped = true;
        Some(v)
    }
}

impl<T> AsyncConsumer<T> {
    /// Poll-based [`recv`](Self::recv), for a hand-written future.
    ///
    /// Most code should call `recv`. `Poll::Ready(None)` means the producer is
    /// gone and the ring is empty. `Poll::Ready(Some)` has removed that item.
    /// `Poll::Pending` has removed nothing.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. Dropping the future after `Pending` does not lose an item.
    pub fn poll_pop(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        if let Some(v) = self.take() { return Poll::Ready(Some(v)) }
        if !self.signals.producer_alive.load(Acquire) { return Poll::Ready(self.take()); }

        self.signals.not_empty.register(cx.waker());

        if let Some(v) = self.take() { return Poll::Ready(Some(v)) }
        if !self.signals.producer_alive.load(Acquire) { return Poll::Ready(self.take()); }
        Poll::Pending
    }

    fn take(&mut self) -> Option<T> {
        let v = self.inner.pop().ok()?;
        self.signals.not_full.wake();
        Some(v)
    }

    /// Poll-based [`ready`](Self::ready). Removes nothing.
    ///
    /// `Poll::Ready(true)` means at least one item is stored. `Poll::Ready(false)`
    /// means the producer is gone and the ring is empty.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. Nothing is removed.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        if !self.inner.is_empty() {
            return Poll::Ready(true)
        }

        if !self.signals.producer_alive.load(Acquire) {
            return Poll::Ready(!self.inner.is_empty())
        }

        self.signals.not_empty.register(cx.waker());

        if !self.inner.is_empty() {
            return Poll::Ready(true)
        }

        if !self.signals.producer_alive.load(Acquire) {
            return Poll::Ready(!self.inner.is_empty())
        }

        Poll::Pending
    }

    /// Wait until an item is stored, without removing it.
    ///
    /// Returns `true` when [`pop`](Self::pop) or [`pop_batch`](Self::pop_batch)
    /// can make progress. Returns `false` when the producer is gone and the
    /// ring is empty.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. Nothing is removed.
    ///
    /// ```
    /// # fn block_on<F: Future>(f: F) -> F::Output {
    /// #     let mut f = std::pin::pin!(f);
    /// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    /// #     loop { if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v } }
    /// # }
    /// # block_on(async {
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async(4);
    /// tx.push(1).unwrap();
    /// assert!(rx.ready().await);
    /// assert_eq!(rx.pop_batch(8).collect::<Vec<_>>(), vec![1]);
    /// drop(tx);
    /// assert!(!rx.ready().await);
    /// # });
    /// ```
    pub async fn ready(&mut self) -> bool {
        std::future::poll_fn(|cx| self.poll_ready(cx)).await
    }

    /// Wait for the next item.
    ///
    /// Returns `None` only once the producer has been dropped and the ring is
    /// empty. Items pushed before that drop are still returned.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. The item is removed only in the poll that returns it.
    ///
    /// ```
    /// use simplequeues::spsc::AsyncConsumer;
    ///
    /// async fn worker(mut rx: AsyncConsumer<String>) {
    ///     while let Some(job) = rx.recv().await {
    ///         println!("handling {job}");
    ///     }
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<T> {
        std::future::poll_fn(|cx| self.poll_pop(cx)).await
    }

    /// Pop up to `max` items without waiting.
    ///
    /// See [`PopBatch`] for when slots are published and the producer is woken.
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async(8);
    /// tx.push_batch([1, 2, 3, 4]).unwrap();
    /// assert_eq!(rx.pop_batch(2).collect::<Vec<_>>(), vec![1, 2]);
    /// assert_eq!(rx.pop(), Some(3));
    /// ```
    pub fn pop_batch(&mut self, max: usize) -> PopBatch<'_, T> {
        let n = self.inner.slots().min(max);
        PopBatch {
            chunk: self.inner.read_chunk(n).expect("n <= available slots").into_iter(),
            wake: WakeNotFull {
                signals: &self.signals,
                popped: false,
            },
        }
    }

    /// Pop the next item if one is stored. Does not wait.
    ///
    /// `None` can mean "empty for now" or "empty for good". [`try_pop`](Self::try_pop)
    /// tells those apart. A successful pop wakes a producer parked in `send`.
    pub fn pop(&mut self) -> Option<T> {
        self.take()
    }

    /// [`pop`](Self::pop), plus [`PopError::Empty`] versus [`PopError::Disconnected`].
    ///
    /// ```
    /// use simplequeues::PopError;
    ///
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async(2);
    /// assert_eq!(rx.try_pop(), Err(PopError::Empty));
    /// tx.push(1).unwrap();
    /// assert_eq!(rx.try_pop(), Ok(1));
    /// drop(tx);
    /// assert_eq!(rx.try_pop(), Err(PopError::Disconnected));
    /// ```
    pub fn try_pop(&mut self) -> Result<T, PopError> {
        if let Some(v) = self.take() {
            return Ok(v)
        }

        if self.signals.producer_alive.load(Acquire) {
            return Err(PopError::Empty)
        }

        // Producer is gone. Its last pushes happened before the Release store
        // that this Acquire load just synchronized with.
        self.take().ok_or(PopError::Disconnected)
    }

    /// Items stored right now. The producer can push more at any moment.
    pub fn len(&self) -> usize {
        self.inner.slots()
    }

    /// `true` when [`len`](Self::len) would be `0`.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// `true` after the producer has been dropped.
    ///
    /// Items already queued can still be popped.
    ///
    /// ```
    /// let (tx, rx) = simplequeues::spsc::bounded_async::<u8>(2);
    /// assert!(!rx.is_abandoned());
    /// drop(tx);
    /// assert!(rx.is_abandoned());
    /// ```
    pub fn is_abandoned(&self) -> bool {
        !self.signals.producer_alive.load(Acquire)
    }
}

impl<T> AsyncProducer<T> {
    /// Push `item` without waiting.
    ///
    /// On success the item is in the ring and a parked consumer is woken. If
    /// the ring is full, the item comes back as [`Full`] and no wake runs.
    /// Never allocates. The call itself is wait-free; the consumer's executor
    /// may take a lock inside the wake. Realtime threads should use the sync
    /// SPSC producer.
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async(1);
    /// tx.push(1).unwrap();
    /// assert!(tx.push(2).is_err());
    /// assert_eq!(rx.pop(), Some(1));
    /// ```
    pub fn push(&mut self, item: T) -> Result<(), Full<T>> {
        self.inner.push(item).map_err(|rtrb::PushError::Full(v)| Full(v))?;
        self.signals.not_empty.wake();
        Ok(())
    }

    /// Push every item, or push nothing and hand the iterator back.
    ///
    /// Same contract as [`crate::spsc::Producer::push_batch`]: `I::IntoIter`
    /// must be an [`ExactSizeIterator`] with a correct `len`. On success the
    /// consumer is woken once.
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async(2);
    /// let rejected = tx.push_batch([1, 2, 3]).unwrap_err();
    /// assert_eq!(rejected.into_inner().collect::<Vec<_>>(), vec![1, 2, 3]);
    /// assert_eq!(rx.pop(), None);
    ///
    /// tx.push_batch([1, 2]).unwrap();
    /// assert_eq!(rx.pop(), Some(1));
    /// ```
    pub fn push_batch<I>(&mut self, items: I) -> Result<(), Full<I::IntoIter>>
    where
        I: IntoIterator<Item = T>,
        I::IntoIter: ExactSizeIterator,
        {
            let mut iter = items.into_iter();
            let n = iter.len();
            match self.inner.write_chunk_uninit(n) {
                Ok(chunk) => {
                    let written = chunk.fill_from_iter(&mut iter);
                    debug_assert_eq!(written, n, "ExactSizeIterator::len() was wrong");
                    self.signals.not_empty.wake();
                    Ok(())
                },
                Err(_) => Err(Full(iter))
            }
    }

    /// Poll-based [`wait_for_space`](Self::wait_for_space). Inserts nothing.
    ///
    /// `Poll::Ready(true)` means a slot is free. `Poll::Ready(false)` means the
    /// consumer is gone.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. Nothing is inserted.
    pub fn poll_space(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        if !self.signals.consumer_alive.load(Acquire) {
            return Poll::Ready(false);
        }
        if self.inner.slots() > 0 {
            return Poll::Ready(true)
        }

        self.signals.not_full.register(cx.waker());

        if !self.signals.consumer_alive.load(Acquire) {
            return Poll::Ready(false)
        }

        if self.inner.slots() > 0 {
            return Poll::Ready(true)
        }

        Poll::Pending
    }

    /// Wait until the ring has a free slot.
    ///
    /// Returns `true` when a slot is free, and `false` when the consumer is
    /// gone. There is only one producer, so a slot observed here is still free
    /// at the following [`push`](Self::push).
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. Nothing is inserted.
    pub async fn wait_for_space(&mut self) -> bool {
        std::future::poll_fn(|cx| self.poll_space(cx)).await
    }

    /// Push `item`, waiting for a free slot if the ring is full.
    ///
    /// Returns `Err(Closed(item))` when the consumer is gone before the item
    /// is queued. `Ok(())` means the item is in the ring, not that the consumer
    /// has popped it.
    ///
    /// # Cancel safety
    ///
    /// Not cancel-safe. If this future is dropped while it is waiting, `item`
    /// is dropped with it. [`wait_for_space`](Self::wait_for_space) and
    /// [`push`](Self::push) are cancel-safe, and the item stays with the caller:
    ///
    /// ```
    /// # fn block_on<F: Future>(f: F) -> F::Output {
    /// #     let mut f = std::pin::pin!(f);
    /// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    /// #     loop { if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v } }
    /// # }
    /// # block_on(async {
    /// use simplequeues::Full;
    ///
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async::<String>(1);
    /// let mut item = String::from("block");
    /// loop {
    ///     if !tx.wait_for_space().await {
    ///         break; // the consumer is gone; `item` is still ours
    ///     }
    ///     match tx.push(item) {
    ///         Ok(()) => break,
    ///         Err(Full(back)) => item = back,
    ///     }
    /// }
    /// assert_eq!(rx.pop().as_deref(), Some("block"));
    /// # });
    /// ```
    ///
    /// Dropping a waiting `send` drops the item. The `1` already queued is
    /// unaffected:
    ///
    /// ```
    /// let (mut tx, mut rx) = simplequeues::spsc::bounded_async(1);
    /// tx.push(1).unwrap();
    /// {
    ///     let mut waiting = std::pin::pin!(tx.send(2));
    ///     let waker = std::task::Waker::noop();
    ///     let mut cx = std::task::Context::from_waker(&waker);
    ///     assert!(waiting.as_mut().poll(&mut cx).is_pending());
    /// }
    /// assert_eq!(rx.pop(), Some(1));
    /// assert_eq!(rx.pop(), None);
    /// ```
    pub async fn send(&mut self, item: T) -> Result<(), Closed<T>> {
        let mut item = item;
        loop {
            if !self.wait_for_space().await {
                return Err(Closed(item))
            }
            match self.push(item) {
                Ok(()) => return Ok(()),
                Err(Full(back)) => item = back,
            }
        }
    }

    /// Slots free right now. The consumer can free more at any moment.
    pub fn free_slots(&self) -> usize {
        self.inner.slots()
    }

    /// `true` after the consumer has been dropped.
    ///
    /// A later [`push`](Self::push) can still fill the ring. [`send`](Self::send)
    /// returns [`Closed`] once it observes this.
    ///
    /// ```
    /// let (tx, rx) = simplequeues::spsc::bounded_async::<u8>(2);
    /// assert!(!tx.is_abandoned());
    /// drop(rx);
    /// assert!(tx.is_abandoned());
    /// ```
    pub fn is_abandoned(&self) -> bool {
        !self.signals.consumer_alive.load(Acquire)
    }
}

impl<T> Drop for AsyncProducer<T> {
    fn drop(&mut self) {
        self.signals.producer_alive.store(false, Release);
        self.signals.not_empty.wake();
    }
}
impl<T> Drop for AsyncConsumer<T> {
    fn drop(&mut self) {
        self.signals.consumer_alive.store(false, Release);
        self.signals.not_full.wake();
    }
}

/// Yields items until the producer is gone and the ring is drained.
///
/// `poll_next` is [`AsyncConsumer::poll_pop`]. The consumer is [`Unpin`].
/// Dropping the stream does not remove an item.
impl<T> futures_core::Stream for AsyncConsumer<T> {
    type Item = T;
    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_pop(cx)        
    }
}

/// Create a bounded async SPSC queue that can hold `capacity` items.
///
/// The producer and the consumer are each unique. Move them onto the tasks
/// that own them. Any executor can poll the waiting methods; this function
/// does not start one.
///
/// # Allocation
///
/// The ring and one small shared block of wakers are allocated here. Later
/// `push`, `pop`, `send`, `recv`, `ready`, and `wait_for_space` calls do not
/// allocate. A wake still enters the executor, which may lock or allocate on
/// its own. Realtime code should use [`crate::spsc::bounded`].
///
/// # Panics
///
/// Panics if `capacity > usize::MAX / 2`.
///
/// A capacity of `0` does not panic and can never store an item. Use `1` or more.
///
/// # Example
///
/// ```
/// # fn block_on<F: Future>(f: F) -> F::Output {
/// #     let mut f = std::pin::pin!(f);
/// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
/// #     loop { if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v } }
/// # }
/// # block_on(async {
/// use simplequeues::spsc;
///
/// let (mut tx, mut rx) = spsc::bounded_async(4);
/// tx.send(1).await.unwrap();
/// tx.push(2).unwrap();
/// assert_eq!(rx.recv().await, Some(1));
/// assert_eq!(rx.pop(), Some(2));
/// drop(tx);
/// assert_eq!(rx.recv().await, None);
/// # });
/// ```
pub fn bounded_async<T>(capacity: usize) -> (AsyncProducer<T>, AsyncConsumer<T>) {
    let (tx, rx) = rtrb::RingBuffer::new(capacity);
    let signals = Arc::new(Signals {
        not_empty: AtomicWaker::new(),
        not_full: AtomicWaker::new(),
        producer_alive: AtomicBool::new(true),
        consumer_alive: AtomicBool::new(true),
    });
    (
        AsyncProducer { inner: tx, signals: Arc::clone(&signals) },
        AsyncConsumer { inner: rx, signals }
    )
}
