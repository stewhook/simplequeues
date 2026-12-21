use std::{sync::{Arc, atomic::{AtomicBool, Ordering::{Acquire, Release}}}, task::{Context, Poll}};

use atomic_waker::AtomicWaker;

use crate::{Closed, Full, PopError};

struct Signals {
    not_empty: AtomicWaker,
    not_full: AtomicWaker,
    producer_alive: AtomicBool,
    consumer_alive: AtomicBool,
}
pub struct AsyncProducer<T> {
    inner: rtrb::Producer<T>,
    signals: Arc<Signals>
}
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

    pub async fn ready(&mut self) -> bool {
        std::future::poll_fn(|cx| self.poll_ready(cx)).await
    }

    pub async fn recv(&mut self) -> Option<T> {
        std::future::poll_fn(|cx| self.poll_pop(cx)).await
    }

    // Non-awaiting functions and general helper functions for the async consumer below here:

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

    pub fn pop(&mut self) -> Option<T> {
        self.take()
    }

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

    pub fn len(&self) -> usize {
        self.inner.slots()
    }
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn is_abandoned(&self) -> bool {
        !self.signals.producer_alive.load(Acquire)
    }
}

impl<T> AsyncProducer<T> {
    pub fn push(&mut self, item: T) -> Result<(), Full<T>> {
        self.inner.push(item).map_err(|rtrb::PushError::Full(v)| Full(v))?;
        self.signals.not_empty.wake();
        Ok(())
    }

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

    pub async fn wait_for_space(&mut self) -> bool {
        std::future::poll_fn(|cx| self.poll_space(cx)).await
    }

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

    pub fn free_slots(&self) -> usize {
        self.inner.slots()
    }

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

impl<T> futures_core::Stream for AsyncConsumer<T> {
    type Item = T;
    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_pop(cx)        
    }
}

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
