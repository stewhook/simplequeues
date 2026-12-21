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
    
}