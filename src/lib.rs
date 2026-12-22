//! Bounded lock-free queues with one `Producer` / `Consumer` shape.
//!
//! Each queue allocates its storage when it is created. Push and pop move
//! items. A push into a full queue hands the item back in [`Full`], so a full
//! queue does not drop it. Handles can move to another thread when `T: Send`.
//! Cloning a handle never requires `T: Clone`.
//!
//! # Choose a queue
//!
//! | Situation | Construct | Sharing | What a call does |
//! | --- | --- | --- | --- |
//! | One producer thread and one consumer thread, including a realtime thread | [`spsc::bounded`] | Move each handle. Methods take `&mut self`. | Wait-free. The call finishes in a bounded number of its own steps. |
//! | Many producers, many consumers, or both | [`mpmc::bounded`] | [`Clone`]. Methods take `&self`. | Returns immediately. A peer paused mid-operation can stall the slot it has claimed. |
//! | The same splits, but a task should sleep until the queue changes | `spsc::bounded_async`, `mpmc::bounded_async` | Same rules as the sync pair | Parks the task. Enable the `async` feature. Works with any executor. |
//!
//! The async handles are separate types. A sync `push` never registers a waker
//! and never enters an executor.
//!
//! `spsc::bounded_async` and `mpmc::bounded_async` exist only with the `async`
//! feature. On those types, read `ready` and `send` first. docs.rs builds this
//! crate with `--all-features`, so those pages are in the published API docs.
//!
//! # Install
//!
//! ```toml
//! simplequeues = "0.2.0"
//! ```
//!
//! Async waiting:
//!
//! ```toml
//! simplequeues = { version = "0.2.0", features = ["async"] }
//! ```
//!
//! The default build does not depend on `atomic-waker`, `event-listener`, or
//! `futures-core`.
//!
//! # Example
//!
//! ```
//! use simplequeues::mpmc;
//!
//! let (tx, rx) = mpmc::bounded(8);
//! tx.clone().push(1).unwrap();
//! tx.push(2).unwrap();
//! drop(tx);
//!
//! assert_eq!(rx.pop(), Some(1));
//! assert_eq!(rx.try_pop(), Ok(2));
//! assert_eq!(rx.try_pop(), Err(simplequeues::PopError::Disconnected));
//! ```
//!
//! # Empty is not closed
//!
//! `pop` returning `None` means the queue has nothing in it right now. Producers
//! may still push. [`PopError`] separates the two:
//!
//! * [`PopError::Empty`]: nothing queued, and a producer still exists.
//! * [`PopError::Disconnected`]: nothing queued, and every producer is gone.
//!
//! On the MPMC consumer, [`try_pop`](mpmc::Consumer::try_pop) is the method that
//! reports this. On the SPSC consumer there is no `try_pop`; after
//! [`is_abandoned`](spsc::Consumer::is_abandoned) becomes true, pop one more
//! time. The producer can push and drop in the gap after an empty pop, and that
//! last pop is what observes the item.
//!
//! `Ok` from `push` or `send` means the item is in the queue. It does not mean a
//! consumer has taken it. After every consumer is gone, a sync `push` still
//! succeeds until the queue fills. Those items are dropped with the queue when
//! the last producer drops. Async `send` returns
//! [`Closed`] instead of queueing when it observes that no consumer is left.
//!
//! # Async waiting
//!
//! `recv` and `ready` are cancel-safe: an item leaves the queue only in the poll
//! that returns it. `send` is not. The future owns the item, and dropping the
//! future (a lost `select!` branch) drops the item. To keep it, wait with
//! `wait_for_space` and then `push`. Both of those are cancel-safe. The pattern
//! is written out on `AsyncProducer::send`.
//!
//! Inside `select!` on an MPMC consumer, use `recv` or `ready`. `poll_pop` stores
//! its wait registration on the handle; abandoning that poll can take a wakeup
//! that another consumer needed. `ready` plus `pop_batch` is the batch form:
//! `ready` does not remove anything.
//!
//! `AsyncConsumer` implements `futures_core::Stream`. Combinators such as `next`
//! come from the `futures` crate, which this library does not depend on.
//!
//! # Allocation and realtime
//!
//! Construction allocates the buffer. Sync push and pop do not allocate after
//! that. Async SPSC push and pop do not allocate after that either, but they do
//! wake a task, and the executor behind that wake may lock. A realtime thread
//! should call [`spsc::Producer::push`] and [`spsc::Consumer::pop`].
//!
//! Async MPMC `push`, `pop`, `recv`, `ready`, `send`, and `wait_for_space` do
//! not allocate, including when they wait. `poll_pop`, `poll_ready`, and
//! `Stream::poll_next` allocate a small listener when the task actually sleeps.
//!
//! Values of `T` allocate on their own when their own code does. The queue does
//! not add an allocation per item.
//!
//! # What this crate does not provide
//!
//! Unbounded queues, thread-blocking `recv`, and `Sink` implementations. Sync
//! methods return immediately. Async methods park the current task and run on
//! Tokio, smol, or `futures::executor` without a runtime dependency.
//!
//! The queues underneath are [`rtrb`](https://docs.rs/rtrb) (SPSC) and
//! [`crossbeam-queue`](https://docs.rs/crossbeam-queue)'s `ArrayQueue` (MPMC).
//! This crate is the shared API, the disconnect errors, the batch helpers, and
//! the async waiting. Chunk-level access to the ring stays with `rtrb`.
//!
//! Contributor notes for the wait protocol live in `docs/architecture.md` in the
//! repository.

#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_auto_cfg))]

#[doc(alias = "ring")]
pub mod spsc;
#[doc(alias = "mpsc")]
pub mod mpmc;

mod error;
pub use error::{Closed, Full, PopError};

#[cfg(feature = "async")]
mod spsc_async;
#[cfg(feature = "async")]
mod mpmc_async;
