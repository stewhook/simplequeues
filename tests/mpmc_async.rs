#![cfg(feature = "async")]

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use simplequeues::mpmc::{self, AsyncConsumer, AsyncProducer};

struct ThreadWaker(thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) { self.0.unpark() }
}

/// Minimal executor: polls on the current thread, parks until woken.
fn block_on<F: Future>(f: F) -> F::Output {
    let mut f = pin!(f);
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v }
        thread::park();
    }
}

/// Poll a future once, then drop it: what happens to the losing branch of a `select!`.
fn poll_once_and_cancel<F: Future>(f: F) {
    let mut f = pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(f.as_mut().poll(&mut cx).is_pending(), "expected the future to wait");
}

fn assert_send<T: Send>(_: &T) {}

#[test]
fn handles_and_futures_are_send() {
    let (tx, rx) = mpmc::bounded_async::<u8>(1);
    assert_send(&tx.send(1));
    assert_send(&tx.wait_for_space());
    assert_send(&rx.recv());
    assert_send(&rx.ready());
    fn assert_sync<T: Sync>() {}
    assert_sync::<AsyncProducer<u8>>();
    assert_sync::<AsyncConsumer<u8>>();
}

#[test]
fn cancelled_recv_does_not_steal_wakeup() {
    let (tx, a) = mpmc::bounded_async::<u32>(4);
    let b = a.clone();
    poll_once_and_cancel(a.recv());

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || { let _ = done_tx.send(block_on(b.recv())); });
    thread::sleep(Duration::from_millis(50));
    tx.push(1).unwrap();

    assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)), Ok(Some(1)));
    drop(a);
}

#[test]
fn cancelled_ready_does_not_steal_wakeup() {
    let (tx, a) = mpmc::bounded_async::<u32>(4);
    let b = a.clone();
    poll_once_and_cancel(a.ready());

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || { let _ = done_tx.send(block_on(b.ready())); });
    thread::sleep(Duration::from_millis(50));
    tx.push(1).unwrap();

    assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)), Ok(true));
    drop(a);
}

#[test]
fn cancelled_wait_for_space_does_not_steal_wakeup() {
    let (a, rx) = mpmc::bounded_async::<u32>(1);
    a.push(0).unwrap();
    let b = a.clone();
    poll_once_and_cancel(a.wait_for_space());

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || { let _ = done_tx.send(block_on(b.send(1)).is_ok()); });
    thread::sleep(Duration::from_millis(50));
    assert_eq!(rx.pop(), Some(0));

    assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)), Ok(true));
    assert_eq!(rx.pop(), Some(1));
    drop(a);
}

#[test]
fn last_producer_drop_wakes_every_consumer() {
    let (tx, rx) = mpmc::bounded_async::<u32>(4);
    let waiters: Vec<_> = (0..4).map(|_| {
        let rx = rx.clone();
        thread::spawn(move || block_on(rx.recv()))
    }).collect();
    thread::sleep(Duration::from_millis(50));
    drop(tx);
    for w in waiters { assert_eq!(w.join().unwrap(), None); }
}

#[test]
fn last_consumer_drop_returns_item_to_every_sender() {
    let (tx, rx) = mpmc::bounded_async::<u32>(1);
    tx.push(0).unwrap();
    let senders: Vec<_> = (1..4).map(|i| {
        let tx = tx.clone();
        thread::spawn(move || block_on(tx.send(i)).map_err(|e| e.into_inner()))
    }).collect();
    thread::sleep(Duration::from_millis(50));
    drop(rx);
    let mut returned: Vec<_> = senders.into_iter().map(|s| s.join().unwrap().unwrap_err()).collect();
    returned.sort();
    assert_eq!(returned, [1, 2, 3]);
}

/// Tiny capacity forces both sides to wait constantly. A lost wakeup shows up as a hang.
#[test]
fn stress_every_item_delivered_once() {
    const PRODUCERS: usize = 4;
    const CONSUMERS: usize = 4;
    const PER_PRODUCER: usize = 25_000;

    let (tx, rx) = mpmc::bounded_async::<usize>(2);
    let sum = Arc::new(AtomicUsize::new(0));
    let count = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();

    for p in 0..PRODUCERS {
        let tx = tx.clone();
        threads.push(thread::spawn(move || {
            for i in 0..PER_PRODUCER { block_on(tx.send(p * PER_PRODUCER + i)).unwrap(); }
        }));
    }
    for c in 0..CONSUMERS {
        let rx = rx.clone();
        let (sum, count) = (Arc::clone(&sum), Arc::clone(&count));
        threads.push(thread::spawn(move || {
            let record = |v: usize| {
                sum.fetch_add(v, Ordering::Relaxed);
                count.fetch_add(1, Ordering::Relaxed);
            };
            if c % 2 == 0 {
                while let Some(v) = block_on(rx.recv()) { record(v) }
            } else {
                while block_on(rx.ready()) {
                    for v in rx.pop_batch(3) { record(v) }
                }
            }
        }));
    }
    drop((tx, rx));
    for t in threads { t.join().unwrap(); }

    let total = PRODUCERS * PER_PRODUCER;
    assert_eq!(count.load(Ordering::Relaxed), total);
    assert_eq!(sum.load(Ordering::Relaxed), total * (total - 1) / 2);
}
