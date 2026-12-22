//! What crosses from backend threads to the UI thread.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use rune::Waker;

/// Something for the UI thread to apply.
pub(crate) enum Landed<S> {
    /// The call with this id has finished, or its work died.
    Call(u64),
    Emit(Box<dyn FnOnce(&mut S) + Send>),
}

/// An ordered queue that wakes the UI once per batch.
pub(crate) struct Inbox<S> {
    queue: Mutex<Queue<S>>,
    landed: Condvar,
}

struct Queue<S> {
    items: VecDeque<Landed<S>>,
    waker: Option<Waker>,
    /// The waker was called and the UI hasn't started a batch since.
    woken: bool,
    closed: bool,
}

impl<S> Inbox<S> {
    pub fn new() -> Self {
        Self {
            queue: Mutex::new(Queue {
                items: VecDeque::new(),
                waker: None,
                woken: false,
                closed: false,
            }),
            landed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Queue<S>> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `item`, or drops it and returns false once closed.
    pub fn push(&self, item: Landed<S>) -> bool {
        let mut queue = self.lock();
        if queue.closed {
            drop(queue); // `item` may own an emitter, so it drops outside the lock.
            return false;
        }
        queue.items.push_back(item);
        self.landed.notify_all();
        wake(queue);
        true
    }

    pub fn attach(&self, waker: Waker) {
        let mut queue = self.lock();
        queue.waker = Some(waker);
        queue.woken = false;
        wake(queue);
    }

    /// Starts a batch: later items wake the UI again. Returns how many items it holds.
    pub fn begin(&self) -> usize {
        let mut queue = self.lock();
        queue.woken = false;
        queue.items.len()
    }

    pub fn pop(&self) -> Option<Landed<S>> {
        self.lock().items.pop_front()
    }

    /// Blocks until something is queued or `deadline` passes.
    pub fn wait(&self, deadline: Instant) {
        let timeout = deadline.saturating_duration_since(Instant::now());
        let queue = self.lock();
        let _ = self
            .landed
            .wait_timeout_while(queue, timeout, |queue| queue.items.is_empty());
    }

    pub fn close(&self) {
        let mut queue = self.lock();
        queue.closed = true;
        let dropped = (std::mem::take(&mut queue.items), queue.waker.take());
        drop(queue);
        drop(dropped);
    }
}

/// Calls the waker if a batch is waiting and it hasn't been called yet, after unlocking.
fn wake<S>(mut queue: MutexGuard<'_, Queue<S>>) {
    if queue.woken || queue.items.is_empty() {
        return;
    }
    if let Some(waker) = queue.waker.clone() {
        queue.woken = true;
        drop(queue);
        waker();
    }
}

/// Pushes updates from backend code into the UI: log lines, progress, events.
///
/// Get one from [`Bridge::emitter`](crate::Bridge::emitter) and move it into backend work.
pub struct Emitter<S> {
    pub(crate) inbox: Arc<Inbox<S>>,
}

impl<S> Emitter<S> {
    /// Queues `update` to run on the UI thread, in order with everything else that lands.
    ///
    /// Returns false, dropping `update`, once the [`Bridge`](crate::Bridge) is gone; a long-running
    /// task can stop then. The queue has no limit, so batch very chatty sources.
    pub fn emit(&self, update: impl FnOnce(&mut S) + Send + 'static) -> bool {
        self.inbox.push(Landed::Emit(Box::new(update)))
    }
}

impl<S> Clone for Emitter<S> {
    fn clone(&self) -> Self {
        Self {
            inbox: Arc::clone(&self.inbox),
        }
    }
}
