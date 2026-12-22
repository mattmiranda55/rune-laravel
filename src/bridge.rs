use std::any::Any;
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tokio::task::AbortHandle;

use crate::inbox::{Inbox, Landed};
use crate::{Backend, Emitter};

/// Sends work to the [`Backend`] and applies the answers to the UI state `S`.
///
/// Keep it in `S`, call [`attach`](Self::attach) from `AppSpec::setup` and
/// [`drain`](Self::drain) from `AppSpec::poll`. It stays on the UI thread; only an [`Emitter`]
/// leaves it. Dropping the bridge aborts the calls it still has running.
pub struct Bridge<S: 'static> {
    backend: Backend,
    inbox: Arc<Inbox<S>>,
    calls: Rc<Calls<S>>,
}

impl<S: 'static> Bridge<S> {
    /// Creates a bridge to `backend`.
    #[must_use]
    pub fn new(backend: Backend) -> Self {
        Self {
            backend,
            inbox: Arc::new(Inbox::new()),
            calls: Rc::new(Calls {
                next: Cell::new(0),
                pending: RefCell::default(),
            }),
        }
    }

    /// The backend that runs this bridge's work.
    #[must_use]
    pub fn backend(&self) -> &Backend {
        &self.backend
    }

    /// Sets the waker that makes Rune poll when something lands. Call it from `AppSpec::setup`.
    ///
    /// Wakes right away if something landed before. A second call replaces the waker.
    pub fn attach(&self, waker: rune::Waker) {
        self.inbox.attach(waker);
    }

    /// Runs `work` on the backend, in the application's scope; `done` runs on the UI thread with
    /// its output.
    ///
    /// If `work` panics, the panic is logged and `done` never runs. Return a `Result` from `work`
    /// to show failures.
    pub fn call<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
        done: impl FnOnce(&mut S, T) + 'static,
    ) -> Call {
        self.start(None, work, done)
    }

    /// Like [`call`](Self::call), but a newer call under the same `key` aborts this one, and its
    /// answer never lands. [`debounce`](Self::debounce) shares the keys.
    pub fn latest<T: Send + 'static>(
        &self,
        key: impl Into<Cow<'static, str>>,
        work: impl Future<Output = T> + Send + 'static,
        done: impl FnOnce(&mut S, T) + 'static,
    ) -> Call {
        let key = key.into();
        self.cancel(&key);
        self.start(Some(key), work, done)
    }

    /// Drops the pending [`latest`](Self::latest) or [`debounce`](Self::debounce) call under `key`,
    /// if there is one.
    pub fn cancel(&self, key: &str) {
        self.calls.cancel(key);
    }

    /// Like [`latest`](Self::latest), but `work` starts once `delay` passes without a newer call
    /// under `key`: for searches and saves while someone types.
    ///
    /// A newer call aborts the older one even when its work has already started.
    pub fn debounce<T: Send + 'static>(
        &self,
        key: impl Into<Cow<'static, str>>,
        delay: Duration,
        work: impl Future<Output = T> + Send + 'static,
        done: impl FnOnce(&mut S, T) + 'static,
    ) -> Call {
        let work = async move {
            tokio::time::sleep(delay).await;
            work.await
        };
        self.latest(key, work, done)
    }

    /// A handle that backend code uses to push updates into the UI.
    #[must_use]
    pub fn emitter(&self) -> Emitter<S> {
        Emitter {
            inbox: Arc::clone(&self.inbox),
        }
    }

    /// How many calls haven't landed yet: running, debounced, or waiting for a
    /// [`drain`](Self::drain).
    #[must_use]
    pub fn pending(&self) -> usize {
        self.calls.pending.borrow().len()
    }

    /// Applies everything that has landed, in order. Return its result from `AppSpec::poll`.
    ///
    /// True when a `done` or an emitted update ran. What lands during the drain waits for the next
    /// one and wakes the UI for it. The closures may use the bridge, including to start calls.
    pub fn drain(state: &mut S, bridge: fn(&S) -> &Self) -> bool {
        // Own both ends: a closure may replace the bridge.
        let (inbox, calls) = {
            let bridge = bridge(state);
            (Arc::clone(&bridge.inbox), Rc::clone(&bridge.calls))
        };

        let mut ran = false;
        for _ in 0..inbox.begin() {
            // Popping one at a time keeps the rest queued if a closure panics.
            match inbox.pop() {
                Some(Landed::Call(id)) => {
                    // An aborted call isn't pending any more.
                    let call = calls.pending.borrow_mut().remove(&id);
                    ran |= call.is_some_and(|call| (call.land)(state));
                }
                Some(Landed::Emit(update)) => {
                    update(state);
                    ran = true;
                }
                None => break,
            }
        }
        ran
    }

    /// For headless tests: drains until no call is pending and nothing is queued, or `timeout`
    /// passes. True if no call is pending.
    pub fn settle(state: &mut S, bridge: fn(&S) -> &Self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let ran = Self::drain(state, bridge);
            let settled = bridge(state).pending() == 0;
            if (settled && !ran) || Instant::now() >= deadline {
                return settled;
            }
            if !settled {
                let inbox = Arc::clone(&bridge(state).inbox);
                inbox.wait(deadline);
            }
        }
    }

    fn start<T: Send + 'static>(
        &self,
        key: Option<Cow<'static, str>>,
        work: impl Future<Output = T> + Send + 'static,
        done: impl FnOnce(&mut S, T) + 'static,
    ) -> Call {
        let id = self.calls.next.get();
        self.calls.next.set(id + 1);

        let (answer, output) = oneshot::channel();
        let landing = Landing {
            inbox: Arc::clone(&self.inbox),
            id,
            answer: Some(answer),
        };
        let app = self.backend.app().clone();
        let task = self.backend.spawn_bare(async move {
            // Moved in before the first poll, so it lands even if the runtime never polls this.
            let landing = landing;
            match catch(app.scope(async || work.await)).await {
                Ok(output) => landing.finish(output),
                Err(panic) => {
                    tracing::error!(panic = message(&*panic), "work for the UI panicked");
                }
            }
        });

        let call = Pending {
            key,
            task: task.abort_handle(),
            land: Box::new(move |state| {
                let mut output = output;
                output.try_recv().map(|output| done(state, output)).is_ok()
            }),
        };
        self.calls.pending.borrow_mut().insert(id, call);

        let calls: Weak<Calls<S>> = Rc::downgrade(&self.calls);
        Call { id, calls }
    }
}

impl<S: 'static> Drop for Bridge<S> {
    fn drop(&mut self) {
        self.inbox.close();
        let pending = self.calls.pending.take();
        pending.into_values().for_each(Pending::abort);
    }
}

/// One call started by a [`Bridge`]. Dropping it does not cancel the call.
///
/// It stays on the UI thread, like the call's `done`.
pub struct Call {
    id: u64,
    calls: Weak<dyn CallTable>,
}

impl Call {
    /// Stops the work at its next `.await` and drops `done`, even if the answer has landed but
    /// hasn't been drained. Does nothing once the call is finished.
    pub fn abort(&self) {
        if let Some(calls) = self.calls.upgrade() {
            calls.abort(self.id);
        }
    }

    /// True once nothing more will happen: `done` has started, or the call was aborted, replaced,
    /// or released after a panic.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.calls
            .upgrade()
            .is_none_or(|calls| !calls.is_pending(self.id))
    }
}

/// The calls that haven't landed, by id.
///
/// `RefCell` borrows never span user code: a removed call drops or runs after the borrow ends.
struct Calls<S> {
    next: Cell<u64>,
    pending: RefCell<HashMap<u64, Pending<S>>>,
}

struct Pending<S> {
    key: Option<Cow<'static, str>>,
    task: AbortHandle,
    /// Runs `done` with the answer, or returns false if the work died without one.
    land: Box<dyn FnOnce(&mut S) -> bool>,
}

impl<S> Pending<S> {
    fn abort(self) {
        // Dropping the answer's receiver first tells `Landing` that nobody is waiting.
        drop(self.land);
        self.task.abort();
    }
}

impl<S> Calls<S> {
    fn cancel(&self, key: &str) {
        let id = self
            .pending
            .borrow()
            .iter()
            .find_map(|(id, call)| (call.key.as_deref() == Some(key)).then_some(*id));
        if let Some(id) = id {
            self.abort(id);
        }
    }
}

/// [`Calls`] without its state type, for [`Call`].
trait CallTable {
    fn abort(&self, id: u64);
    fn is_pending(&self, id: u64) -> bool;
}

impl<S> CallTable for Calls<S> {
    fn abort(&self, id: u64) {
        let call = self.pending.borrow_mut().remove(&id);
        if let Some(call) = call {
            call.abort();
        }
    }

    fn is_pending(&self, id: u64) -> bool {
        self.pending.borrow().contains_key(&id)
    }
}

/// The backend's end of a call. It always reports back, so `pending` can't get stuck: with the
/// answer, or without one when the work panics or the runtime shuts down.
struct Landing<S, T> {
    inbox: Arc<Inbox<S>>,
    id: u64,
    answer: Option<oneshot::Sender<T>>,
}

impl<S, T> Landing<S, T> {
    fn finish(mut self, output: T) {
        if let Some(answer) = self.answer.take()
            && answer.send(output).is_ok()
        {
            self.inbox.push(Landed::Call(self.id));
        }
    }
}

impl<S, T> Drop for Landing<S, T> {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take()
            && !answer.is_closed()
        {
            drop(answer);
            self.inbox.push(Landed::Call(self.id));
        }
    }
}

/// Runs `work`, returning its panic as an error.
async fn catch<T>(work: impl Future<Output = T>) -> Result<T, Box<dyn Any + Send>> {
    let mut work = pin!(work);
    poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => Poll::Ready(Err(panic)),
        },
    )
    .await
}

fn message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("not a string")
}
