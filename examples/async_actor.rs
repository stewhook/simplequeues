//! Several producers submit work. One consumer drains it in batches.
//!
//! The library does not depend on an executor. This example parks threads with
//! a small `block_on` so the same `ready` + `pop_batch` loop from the README
//! can run under `cargo run`.
//!
//! ```text
//! cargo run --example async_actor --features async
//! ```

fn main() {
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;

    use simplequeues::mpmc;

    struct ThreadWaker(thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
        let mut context = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
                return value;
            }
            thread::park();
        }
    }

    let (tx, rx) = mpmc::bounded_async::<u32>(4);

    let producers: Vec<_> = (0..3)
        .map(|id| {
            let tx = tx.clone();
            thread::spawn(move || {
                for n in 0..5 {
                    block_on(tx.send(id * 10 + n)).unwrap();
                }
            })
        })
        .collect();

    let actor = thread::spawn(move || {
        block_on(async move {
            let mut got = Vec::new();
            while rx.ready().await {
                for value in rx.pop_batch(8) {
                    got.push(value);
                }
            }
            got
        })
    });

    for producer in producers {
        producer.join().unwrap();
    }
    // The clones inside the workers are gone. Dropping this last producer
    // wakes `ready` once the queue has been drained.
    drop(tx);

    let mut got = actor.join().unwrap();
    got.sort();
    let expected: Vec<u32> = (0..3)
        .flat_map(|id| (0..5).map(move |n| id * 10 + n))
        .collect();
    assert_eq!(got, expected);
    println!("actor handled {} commands", got.len());
}
