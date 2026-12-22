//! Async bounded multi-producer, multi-consumer queue.
//!
//! Public behavior is documented on [`AsyncProducer`], [`AsyncConsumer`], and
//! [`bounded_async`]. This module is private; those items are re-exported from
//! [`crate::mpmc`].
//!
//! # Invariants
//!
//! 1. Arm a listener, re-check the queue and the live-handle count, and only
//!    then await. A push or drop in the gap has to be caught by the second check.
//! 2. `Drop` publishes the new count with `Release` before `notify`. A waiter
//!    that observes zero with `Acquire` then pops (or looks for a free slot)
//!    again, so a push that happened before the drop is still visible.
//! 3. The last producer (`fetch_sub` returns 1) notifies `not_empty` with
//!    `usize::MAX`. The last consumer does the same on `not_full`. Earlier drops
//!    notify nobody.
//! 4. `recv`, `ready`, `send`, and `wait_for_space` use a stack `listener!` and
//!    never write `AsyncConsumer::listener`. Dropping that stack listener
//!    forwards a notification it already received, which is why cancelling one
//!    waiter does not swallow a wakeup meant for another. `poll_pop`,
//!    `poll_ready`, and `Stream::poll_next` store a heap listener on the handle.
//!    Stopping after `Pending` on those methods can hold a wakeup.
//! 5. `bounded_async` calls `notify(0)` on both events so their heap state
//!    exists before the first real push. The four waiting methods above stay on
//!    the stack listener and do not allocate. `Event::listen` (the poll methods)
//!    allocates when the task actually sleeps.
//! 6. `PopBatch` notifies `not_full` once, from `Drop`, for the number of items
//!    it popped. `Iterator::next` must not also notify.

use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}}, task::{Context, Poll}};

use crossbeam_queue::ArrayQueue;
use event_listener::{Event, EventListener, IntoNotification, listener};

use crate::{Closed, Full, PopError};

struct AsyncShared<T> {
    queue: ArrayQueue<T>,
    producers: AtomicUsize,
    consumers: AtomicUsize,
    not_empty: Event,
    not_full: Event,
}

/// The sending half of an async MPMC queue. Create one with [`bounded_async`].
///
/// Clone it to get more producers. Every method takes `&self`, so sharing one
/// producer by reference works too.
///
/// When the last producer is dropped, every waiting consumer wakes up, drains
/// whatever is still queued, and then sees the queue as closed.
pub struct AsyncProducer<T> {
    shared: Arc<AsyncShared<T>>
}

/// The receiving half of an async MPMC queue. Create one with [`bounded_async`].
///
/// Clone it to get more consumers. Each item is delivered to exactly one of them.
///
/// When the last consumer is dropped, every producer waiting in
/// [`send`](AsyncProducer::send) wakes up and gets its item back as `Err(Closed(item))`.
///
/// # Which method to use
///
/// | You want to...                              | Use                                          |
/// |---------------------------------------------|----------------------------------------------|
/// | wait for one item                           | [`recv`](Self::recv)                         |
/// | wait, then handle a burst of items at once  | [`ready`](Self::ready) + [`pop_batch`](Self::pop_batch) |
/// | take an item only if one is there right now | [`pop`](Self::pop) or [`try_pop`](Self::try_pop) |
/// | treat the queue as a `Stream`               | `StreamExt::next` (from `futures`)           |
///
/// `recv` and `ready` are the right choice inside `select!`. See
/// [`ready`](Self::ready) for a full event-loop example.
pub struct AsyncConsumer<T> {
    shared: Arc<AsyncShared<T>>,
    listener: Option<EventListener>
}

/// Iterator returned by [`AsyncConsumer::pop_batch`].
///
/// Items are popped lazily, one per call to `next`, so only items you actually
/// take are removed. Producers waiting for space are woken once, when this
/// iterator is dropped, for every item it popped.
pub struct PopBatch<'a, T> {
    queue: &'a ArrayQueue<T>,
    remaining: usize,
    popped: usize,
    not_full: &'a Event,
}

impl<T> Iterator for PopBatch<'_, T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        if self.remaining == 0 { return None }
        self.remaining -= 1;
        let item = self.queue.pop()?;
        self.popped += 1;
        Some(item)
    }
}

impl<T> Drop for PopBatch<'_, T> {
    fn drop(&mut self) {
        if self.popped > 0 {
            self.not_full.notify(self.popped.additional());
        }
    }
}

impl<T> Clone for AsyncProducer<T> {
    fn clone(&self) -> Self {
        self.shared.producers.fetch_add(1, Ordering::Relaxed);
        AsyncProducer { shared: Arc::clone(&self.shared) }
    }
}
impl<T> Drop for AsyncProducer<T> {
    fn drop(&mut self) {
        let prev = self.shared.producers.fetch_sub(1, Ordering::Release);
        if prev == 1 {
            self.shared.not_empty.notify(usize::MAX);
        }
    }
}
impl<T> Clone for AsyncConsumer<T> {
    fn clone(&self) -> Self {
        self.shared.consumers.fetch_add(1, Ordering::Relaxed);
        AsyncConsumer { shared: Arc::clone(&self.shared), listener: None }
    }
}
impl<T> Drop for AsyncConsumer<T> {
    fn drop(&mut self) {
        let prev = self.shared.consumers.fetch_sub(1, Ordering::Release);
        if prev == 1 {
            self.shared.not_full.notify(usize::MAX);
        }
    }
}

/// Yields items until every producer is gone and the queue is drained.
///
/// Built on [`poll_pop`](AsyncConsumer::poll_pop), so the same caveat applies:
/// with several consumers, don't leave a stream half-polled for long. In a
/// `select!` loop with several consumers, prefer [`recv`](AsyncConsumer::recv).
impl<T> futures_core::Stream for AsyncConsumer<T> {
    type Item = T;
    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.poll_pop(cx)        
    }
}

impl<T> AsyncProducer<T> {
    /// Wait until the queue has a free slot.
    ///
    /// Returns `true` when there's space, and `false` if every consumer is gone
    /// (nothing you push would ever be read).
    ///
    /// With several producers, `true` means a slot *was* free; another producer
    /// may take it first, so [`push`](Self::push) can still return `Full`.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe: nothing is inserted. A cancelled wait passes any wakeup it
    /// already received on to another waiting producer.
    pub async fn wait_for_space(&self) -> bool {
        loop {
            if self.is_abandoned() { return false }
            if self.free_slots() > 0 { return true }

            listener!(self.shared.not_full => listener);

            if self.is_abandoned() { return false }
            if self.free_slots() > 0 { return true }

            listener.await;
        }
    }

    /// Push `item`, waiting for space if the queue is full.
    ///
    /// Returns `Err(Closed(item))`, handing the item back, if every consumer is gone.
    ///
    /// # Cancel safety
    ///
    /// **Not cancel-safe.** If this future is dropped while waiting (for example,
    /// another `select!` branch wins), `item` is dropped with it. When you need
    /// to keep the item, use [`wait_for_space`](Self::wait_for_space) and
    /// [`push`](Self::push) instead; both are cancel-safe:
    ///
    /// ```
    /// # fn block_on<F: Future>(f: F) -> F::Output {
    /// #     let mut f = std::pin::pin!(f);
    /// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    /// #     loop { if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v } }
    /// # }
    /// # let (tx, rx) = simplequeues::mpmc::bounded_async::<String>(4);
    /// # block_on(async {
    /// use simplequeues::Full;
    ///
    /// let mut item = String::from("order");
    /// loop {
    ///     if !tx.wait_for_space().await {
    ///         break; // every consumer is gone; `item` is still yours
    ///     }
    ///     match tx.push(item) {
    ///         Ok(()) => break,
    ///         Err(Full(back)) => item = back, // another producer took the slot; retry
    ///     }
    /// }
    /// # });
    /// # assert_eq!(rx.pop().as_deref(), Some("order"));
    /// ```
    pub async fn send(&self, mut item: T) -> Result<(), Closed<T>> {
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

    /// Push `item` without waiting. If the queue is full, the item is handed
    /// back as `Err(Full(item))`.
    ///
    /// Wakes one waiting consumer. Never allocates.
    pub fn push(&self, item: T) -> Result<(), Full<T>> {
        self.shared.queue.push(item).map_err(Full)?;
        self.shared.not_empty.notify(1.additional());
        Ok(())
    }

    /// Push items from `iter` until it runs out or the queue fills, without waiting.
    ///
    /// - `Ok(n)`: the iterator ran out; `n` items were pushed.
    /// - `Err(Full(item))`: the queue filled. `item` had already been taken
    ///   from the iterator but didn't fit; everything after it is still in `iter`.
    ///
    /// Wakes up to one consumer per pushed item, with a single notify call.
    /// Not all-or-nothing: other producers can fill the queue partway through.
    pub fn push_iter<I: Iterator<Item = T>>(&self, iter: &mut I) -> Result<usize, Full<T>> {
        let mut pushed = 0;
        for item in iter.by_ref() {
            if let Err(rejected) = self.shared.queue.push(item) {
                if pushed > 0 {
                    self.shared.not_empty.notify(pushed.additional());
                }
                return Err(Full(rejected))
            }
            pushed += 1;
        }
        if pushed > 0 {
            self.shared.not_empty.notify(pushed.additional());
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

impl<T> AsyncConsumer<T> {
    /// Wait for the next item.
    ///
    /// Returns `None` only once every producer has been dropped **and** the queue
    /// is empty. Items pushed before the last producer dropped are still delivered.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. An item is removed only in the poll that returns it, so
    /// dropping this future never loses an item. A cancelled `recv` also passes
    /// any wakeup it already received on to another waiting consumer.
    ///
    /// # Example
    ///
    /// ```
    /// use simplequeues::mpmc::AsyncConsumer;
    ///
    /// async fn worker(rx: AsyncConsumer<String>) {
    ///     while let Some(job) = rx.recv().await {
    ///         println!("handling {job}");
    ///     }
    ///     // Every producer is gone and the queue is drained.
    /// }
    /// ```
    pub async fn recv(&self) -> Option<T> {
        loop {
            if let Some(item) = self.pop() { return Some(item) }
            if self.is_abandoned() { return self.pop() }

            listener!(self.shared.not_empty => listener);

            if let Some(item) = self.pop() { return Some(item) }
            if self.is_abandoned() { return self.pop() }

            listener.await;
        }
    }

    /// Wait until the queue has at least one item, without removing anything.
    ///
    /// Returns `true` when items are available, and `false` once every producer
    /// has been dropped and the queue is empty. Pair it with
    /// [`pop_batch`](Self::pop_batch) to handle a burst of items per wakeup.
    ///
    /// With several consumers, `true` means an item *was* there; another consumer
    /// may take it first, so an empty batch afterwards is normal.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe: nothing is removed. A cancelled `ready` passes any wakeup it
    /// already received on to another waiting consumer.
    ///
    /// # Example: an actor's event loop
    ///
    /// ```ignore
    /// // Uses tokio for `select!` and the timer; the queue itself works with any executor.
    /// let mut tick = tokio::time::interval(Duration::from_secs(1));
    /// loop {
    ///     tokio::select! {
    ///         open = commands.ready() => {
    ///             if !open { break } // every producer is gone and the queue is drained
    ///             for cmd in commands.pop_batch(64) {
    ///                 handle(cmd);
    ///             }
    ///         }
    ///         _ = tick.tick() => heartbeat(),
    ///     }
    /// }
    /// ```
    pub async fn ready(&self) -> bool {
        loop {
            if !self.is_empty() { return true }
            if self.is_abandoned() { return !self.is_empty() }

            listener!(self.shared.not_empty => listener);

            if !self.is_empty() { return true }
            if self.is_abandoned() { return !self.is_empty() }

            listener.await;
        }
    }

    /// Take an item if one is available, without waiting.
    ///
    /// `None` here can mean "empty for now" or "empty for good". Use
    /// [`try_pop`](Self::try_pop) to tell the two apart.
    pub fn pop(&self) -> Option<T> {
        let item = self.shared.queue.pop()?;
        self.shared.not_full.notify(1.additional());
        Some(item)
    }

    /// Take up to `max` items without waiting.
    ///
    /// Items are popped lazily as you iterate, and producers waiting for space are
    /// woken once, when the iterator is dropped. Keep the loop body short, or
    /// collect the batch first, so waiting producers aren't held up.
    ///
    /// ```
    /// let (tx, rx) = simplequeues::mpmc::bounded_async::<u32>(8);
    /// for i in 0..5 { tx.push(i).unwrap(); }
    ///
    /// let first: Vec<u32> = rx.pop_batch(3).collect();
    /// assert_eq!(first, [0, 1, 2]);
    /// assert_eq!(rx.len(), 2);
    /// ```
    pub fn pop_batch(&self, max: usize) -> PopBatch<'_, T> {
        PopBatch {
            queue: &self.shared.queue,
            remaining: max,
            popped: 0,
            not_full: &self.shared.not_full
        }
    }

    /// Like [`pop`](Self::pop), but tells you whether the queue is just empty
    /// ([`PopError::Empty`]) or empty for good ([`PopError::Disconnected`]).
    pub fn try_pop(&self) -> Result<T, PopError> {
        if let Some(item) = self.pop() {
            return Ok(item)
        }

        if self.shared.producers.load(Ordering::Acquire) != 0 {
            return Err(PopError::Empty)
        }

        self.pop().ok_or(PopError::Disconnected)
    }

    /// Poll-based version of [`recv`](Self::recv), for hand-written futures and
    /// streams. Most code should call `recv` instead.
    ///
    /// Between polls, the wait registration is stored in the consumer itself, and
    /// it allocates when it has to wait. If this returns `Pending` and you then
    /// stop polling while other consumers are waiting, the stored registration can
    /// absorb a wakeup meant for them. Keep polling, or drop the consumer.
    /// `recv` and `ready` don't have this caveat.
    pub fn poll_pop(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        loop {
            if let Some(item) = self.pop() {
                self.listener = None;
                return Poll::Ready(Some(item))
            }

            if self.shared.producers.load(Ordering::Acquire) == 0 {
                self.listener = None;
                return Poll::Ready(self.pop())
            }

            if self.listener.is_none() {
                self.listener = Some(self.shared.not_empty.listen());
            }

            if let Some(item) = self.pop() {
                self.listener = None;
                return Poll::Ready(Some(item))
            }

            if self.shared.producers.load(Ordering::Acquire) == 0 {
                self.listener = None;
                return Poll::Ready(self.pop());
            }

            // The listener borrow must end before the next assignment to `self.listener`.
            let notified = {
                let listener = self.listener.as_mut().expect("listener armed");
                std::pin::Pin::new(listener).poll(cx).is_ready()
            };
            if notified {
                self.listener = None;
            } else {
                return Poll::Pending
            }
        }
    }

    /// Poll-based version of [`ready`](Self::ready). Same caveat as
    /// [`poll_pop`](Self::poll_pop).
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        loop {
            if !self.shared.queue.is_empty() {
                self.listener = None;
                return Poll::Ready(true)
            }

            if self.shared.producers.load(Ordering::Acquire) == 0 {
                self.listener = None;
                return Poll::Ready(!self.shared.queue.is_empty())
            }

            if self.listener.is_none() {
                self.listener = Some(self.shared.not_empty.listen());
            }

            if !self.shared.queue.is_empty() {
                self.listener = None;
                return Poll::Ready(true)
            }

            if self.shared.producers.load(Ordering::Acquire) == 0 {
                self.listener = None;
                return Poll::Ready(!self.shared.queue.is_empty())
            }

            // The listener borrow must end before the next assignment to `self.listener`.
            let notified = {
                let listener = self.listener.as_mut().expect("listener armed");
                std::pin::Pin::new(listener).poll(cx).is_ready()
            };
            if notified {
                self.listener = None;
            } else {
                return Poll::Pending
            }
        }
    }

    /// Approximate length. Other handles can change it immediately.
    pub fn len(&self) -> usize { self.shared.queue.len() }
    /// Approximate emptiness. Other handles can change it immediately.
    pub fn is_empty(&self) -> bool { self.shared.queue.is_empty() }
    /// True if every producer has been dropped. Items may still be queued.
    pub fn is_abandoned(&self) -> bool { self.shared.producers.load(Ordering::Acquire) == 0 }
}

/// Create a bounded async MPMC queue with room for `capacity` items.
///
/// Both handles are [`Clone`]. Clone the producer for more senders and the
/// consumer for more receivers; each item goes to exactly one consumer.
/// Works with any executor (Tokio, smol, `futures`), with no runtime dependency.
///
/// # Allocation
///
/// Everything is allocated here. After that, `push`, `pop`, `recv`, `ready`,
/// `send` and `wait_for_space` never allocate, even when they have to wait.
/// The poll-based [`poll_pop`](AsyncConsumer::poll_pop),
/// [`poll_ready`](AsyncConsumer::poll_ready) and the `Stream` impl allocate a
/// small wait registration each time they actually go to sleep.
///
/// # Panics
///
/// Panics if `capacity` is 0.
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
/// use simplequeues::mpmc;
///
/// let (tx, rx) = mpmc::bounded_async::<u32>(64);
///
/// // One producer per task that needs to send.
/// let tx2 = tx.clone();
/// tx.send(1).await.unwrap();
/// tx2.send(2).await.unwrap();
///
/// // Once every producer is gone, the consumer drains what's left, then gets `None`.
/// drop((tx, tx2));
/// assert_eq!(rx.recv().await, Some(1));
/// assert_eq!(rx.recv().await, Some(2));
/// assert_eq!(rx.recv().await, None);
/// # });
/// ```
pub fn bounded_async<T>(capacity: usize) -> (AsyncProducer<T>, AsyncConsumer<T>) {
    let shared = Arc::new(AsyncShared {
        queue: ArrayQueue::new(capacity),
        producers: AtomicUsize::new(1),
        consumers: AtomicUsize::new(1),
        not_empty: Event::new(),
        not_full: Event::new()
    });
    // `Event` allocates its state lazily on first use. Force that here so the
    // first push and pop don't allocate.
    shared.not_empty.notify(0);
    shared.not_full.notify(0);
    (
        AsyncProducer { shared: Arc::clone(&shared) },
        AsyncConsumer { shared: Arc::clone(&shared), listener: None },
    )
}
