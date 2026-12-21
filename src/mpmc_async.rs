use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}}, task::{Context, Poll}};

use crossbeam_queue::ArrayQueue;
use event_listener::{Event, EventListener, IntoNotification};

use crate::{Closed, Full, PopError};

struct AsyncShared<T> {
    queue: ArrayQueue<T>,
    producers: AtomicUsize,
    consumers: AtomicUsize,
    not_empty: Event,
    not_full: Event,
}
pub struct AsyncProducer<T> {
    shared: Arc<AsyncShared<T>>
}
pub struct AsyncConsumer<T> {
    shared: Arc<AsyncShared<T>>,
    listener: Option<EventListener>
}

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

impl<T> futures_core::Stream for AsyncConsumer<T> {
    type Item = T;
    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.poll_pop(cx)        
    }
}

impl<T> AsyncProducer<T> {
    pub async fn wait_for_space(&self) -> bool {
        loop {
            if self.is_abandoned() { return false }
            if self.free_slots() > 0 { return true }

            let listener = self.shared.not_full.listen();

            if self.is_abandoned() { return false }
            if self.free_slots() > 0 { return true }

            listener.await
        }
    }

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

    pub fn push(&self, item: T) -> Result<(), Full<T>> {
        self.shared.queue.push(item).map_err(Full)?;
        self.shared.not_empty.notify(1.additional());
        Ok(())
    }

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

    pub fn free_slots(&self) -> usize {
        self.shared.queue.capacity().saturating_sub(self.shared.queue.len())
    }

    pub fn is_abandoned(&self) -> bool {
        self.shared.consumers.load(Ordering::Acquire) == 0
    }
}

impl<T> AsyncConsumer<T> {
    pub async fn recv(&mut self) -> Option<T> {
        std::future::poll_fn(|cx| self.poll_pop(cx)).await
    }

    pub async fn ready(&mut self) -> bool {
        std::future::poll_fn(|cx| self.poll_ready(cx)).await
    }

    pub fn pop(&self) -> Option<T> {
        let item = self.shared.queue.pop()?;
        self.shared.not_full.notify(1.additional());
        Some(item)
    }

    pub fn pop_batch(&self, max: usize) -> PopBatch<'_, T> {
        PopBatch {
            queue: &self.shared.queue,
            remaining: max,
            popped: 0,
            not_full: &self.shared.not_full
        }
    }

    pub fn try_pop(&self) -> Result<T, PopError> {
        if let Some(item) = self.pop() {
            return Ok(item)
        }

        if self.shared.producers.load(Ordering::Acquire) != 0 {
            return Err(PopError::Empty)
        }

        self.pop().ok_or(PopError::Disconnected)
    }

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

    pub fn len(&self) -> usize { self.shared.queue.len() }
    pub fn is_empty(&self) -> bool { self.shared.queue.is_empty() }
    pub fn is_abandoned(&self) -> bool { self.shared.producers.load(Ordering::Acquire) == 0 }
}

pub fn bounded_async<T>(capacity: usize) -> (AsyncProducer<T>, AsyncConsumer<T>) {
    let shared = Arc::new(AsyncShared {
        queue: ArrayQueue::new(capacity),
        producers: AtomicUsize::new(1),
        consumers: AtomicUsize::new(1),
        not_empty: Event::new(),
        not_full: Event::new()
    });
    (
        AsyncProducer { shared: Arc::clone(&shared) },
        AsyncConsumer { shared: Arc::clone(&shared), listener: None },
    )
}
