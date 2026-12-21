use std::sync::{Arc, atomic::AtomicBool};

use atomic_waker::AtomicWaker;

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