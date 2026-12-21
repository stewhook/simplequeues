use std::{sync::{Arc, atomic::{AtomicBool, Ordering::{Acquire, Release}}}, task::{Context, Poll}};

use atomic_waker::AtomicWaker;

use crate::Full;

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
}

impl<T> AsyncProducer<T> {
    pub fn push(&mut self, item: T) -> Result<(), Full<T>> {
        self.inner.push(item).map_err(|rtrb::PushError::Full(v)| Full(v))?;
        self.signals.not_empty.wake();
        Ok(())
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