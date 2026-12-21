use std::sync::{Arc, atomic::AtomicUsize};

use crossbeam_queue::ArrayQueue;
use event_listener::{Event, EventListener};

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