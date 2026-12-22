# Architecture

Notes for changing the queues. The public contract lives on the rustdoc of
[`simplequeues`](../src/lib.rs). This file is the part that is easy to break
without a failing type check.

## Files

| File | Who calls it | Role |
| --- | --- | --- |
| `src/lib.rs` | everyone | crate docs, module exports, `Full` / `Closed` / `PopError` |
| `src/error.rs` | everyone | those three error types |
| `src/spsc.rs` | sync SPSC | newtype over `rtrb`. No shared state of its own |
| `src/spsc_async.rs` | `async` feature | `rtrb` plus one `Arc` of two `AtomicWaker`s and two alive flags. `AsyncProducer`, `AsyncConsumer`, `PopBatch`, and `bounded_async` are re-exported from `spsc` |
| `src/mpmc.rs` | sync MPMC | `crossbeam_queue::ArrayQueue` plus producer and consumer counts |
| `src/mpmc_async.rs` | `async` feature | a separate `AsyncShared`. The sync `Shared` is not modified. Re-exported from `mpmc` |
| `tests/mpmc_async.rs` | `async` feature | cancellation, disconnect fan-out, and a small-capacity stress test |
| `examples/async_actor.rs` | `async` feature | several producers, one consumer draining with `ready` + `pop_batch` |

`spsc_async` and `mpmc_async` are private modules. Users write `spsc::bounded_async` and `mpmc::bounded_async`.

Sync and async handles are different types on purpose. A type parameter for "does this queue signal?" would show up on every user, and a sync `push` would be a method on a type that also owns a waker. Sync `push` must not touch one.

## Progress

SPSC push and pop are wait-free. `rtrb` publishes an index with one atomic store and does not loop on the other thread.

MPMC push and pop do not take a lock. They are the Vyukov bounded queue: a producer claims a slot, writes it, then publishes the stamp. A consumer that reaches a claimed-but-unpublished slot spins until that producer finishes. A preempted producer stalls that consumer. The public docs say this in those words. Do not describe MPMC as wait-free.

Async SPSC uses the same ring step, then `AtomicWaker::wake`. The wake runs the executor. The ring step stays wait-free; the method as a whole does not. Realtime threads stay on `spsc::Producer` and `spsc::Consumer`.

## Disconnect

A count or a flag, released on drop, acquired on read.

SPSC sync uses `rtrb`'s `is_abandoned`. That flag flips when the `rtrb` handle drops.

SPSC async cannot use that flag inside `Drop`. Rust drops fields after `Drop::drop` returns, so during `AsyncProducer::drop` the inner `rtrb::Producer` is still alive and `is_abandoned` is still false. The async handles store `producer_alive` and `consumer_alive`. `Drop` does a `Release` store of `false`, then wakes. The peer `Acquire`-loads the flag and only then pops or checks space again. Every push happened before that `Release`, so the second pop sees it.

MPMC sync and async each keep `producers` and `consumers` atomics. `Clone` is hand-written (`fetch_add`) because `#[derive(Clone)]` would require `T: Clone`. `Drop` does `fetch_sub(Release)`. When the previous value was 1, that handle was the last of its kind.

On the async MPMC queue the last producer then `not_empty.notify(usize::MAX)`, and the last consumer does the same on `not_full`. That wakes every waiter, not one.

`try_pop` (and the async SPSC equivalent) pops, and if that was empty and the producer side is gone, pops again. The second pop is the one that observes an item pushed before the `Release` drop. Documenting `pop` + `is_abandoned` without that second pop loses the item. The public docs show `try_pop` for MPMC and an explicit second pop for sync SPSC.

Sync `push` does not fail when consumers are gone. It fills the queue. The items die with the last producer. Async `send` returns `Closed` when it observes that no consumer remains, and it does that check before queueing.

## Waiting

Every wait has the same shape:

1. Succeed if the condition is already true.
2. If the peer is already gone, succeed or return the closed state, and look at the queue once more.
3. Register a waker or arm a listener.
4. Repeat steps 1 and 2.
5. Only then return `Pending` or await.

Skipping step 4 loses the push or drop that happened after the first look and before the registration.

SPSC stores the task in `AtomicWaker` (one waker per side, no allocation). MPMC `recv`, `ready`, `send`, and `wait_for_space` use the `listener!` macro, which builds the listener on the stack. `poll_pop`, `poll_ready`, and `Stream::poll_next` call `Event::listen`, which allocates, and they store that listener in `AsyncConsumer.listener` between polls. `Clone` for the async consumer sets `listener: None` and must not copy a pending listener.

`event-listener` forwards a notification when a notified stack listener is dropped. That is why cancelling `recv` does not steal a wakeup from a sibling consumer. A stored heap listener does not get that treatment if the task stops polling. The tests in `tests/mpmc_async.rs` (`cancelled_recv_does_not_steal_wakeup` and its siblings) are the lock on that behavior.

`bounded_async` for MPMC calls `notify(0)` on both `Event`s. `Event` allocates its state on first use; doing it at construction keeps the first real push from allocating. Leave those calls in place if the public docs still say the fast path does not allocate.

Batch notifies use `notify(n.additional())` once. A loop of `notify(1)` is a different and worse wake pattern. `PopBatch` notifies from `Drop` for the number of items it actually popped, not from each `next`.

## SPSC pop iterators

`rtrb`'s read iterator moves items out in `next` and publishes the new head in its own `Drop`. Until that drop, the producer still sees those slots as occupied, including the ones already yielded.

`spsc_async::PopBatch` holds that iterator in the field `chunk` and a `WakeNotFull` in the field `wake`. Fields drop in declaration order, so the head is published before the producer is woken. Reordering those fields wakes a producer that still cannot push.

Sync `mpmc::pop_batch` is a different iterator: each `next` calls `ArrayQueue::pop`, so the slot is free immediately, and there is no waker to notify.

## What the tests cover

`cargo test` runs the sync doctests and anything not behind the feature.

`cargo test --all-features` also runs `tests/mpmc_async.rs` and the async doctests. The stress test uses capacity 2 so both sides wait constantly. A lost wakeup shows up as a hang. The test has no timeout of its own; kill it if it sits there.

`loom` is a target-gated dev-dependency (`cfg(loom)`). There is no loom test in the tree. `rtrb` and `crossbeam-queue` are not loom-aware, so a model has to stand in for the queue and keep this crate's register-then-check code. Do not point `RUSTFLAGS="--cfg loom"` at the real backends and expect a result.

## Editing checklist

- Sync `push` and `pop` stay free of wakers, `Event`, and `AtomicWaker`.
- SPSC async `Drop` stores the alive flag, then wakes. It does not call `rtrb::is_abandoned`.
- A wait path re-checks after registering.
- The last async MPMC handle notifies with `usize::MAX`. Clones do not.
- `PopBatch` field order on the SPSC side stays `chunk`, then `wake`.
- New public methods get a cancel-safety note when they are async, and they say what `None`, `false`, `Full`, and `Closed` mean.
- `cargo test --doc --all-features` is part of the change. The README examples are not executed by that command; the rustdoc examples are.
