//! The `Bridge` rules, on a real Laravel application without a window.

use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use laravel::Application;
use rune_laravel::{Backend, Bridge, Emitter};
use tokio::sync::oneshot;

const LONG: Duration = Duration::from_secs(10);

fn start() -> Backend {
    let builder = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("APP_NAME", "Nimbus");
    Backend::start(builder).unwrap()
}

struct State {
    bridge: Bridge<State>,
    log: Vec<String>,
}

impl State {
    fn new() -> Self {
        static BACKEND: LazyLock<Backend> = LazyLock::new(start);
        Self::on(BACKEND.clone())
    }

    fn on(backend: Backend) -> Self {
        Self {
            bridge: Bridge::new(backend),
            log: Vec::new(),
        }
    }

    fn drain(&mut self) -> bool {
        Bridge::drain(self, |s| &s.bridge)
    }

    fn settle(&mut self) {
        assert!(
            Bridge::settle(self, |s| &s.bridge, LONG),
            "calls are still pending"
        );
    }

    fn log(&mut self, line: impl Into<String>) {
        self.log.push(line.into());
    }

    /// Attaches a waker that reports each wake.
    fn wakes(&self) -> mpsc::Receiver<()> {
        let (wake, wakes) = mpsc::channel();
        self.bridge.attach(Arc::new(move || {
            let _ = wake.send(());
        }));
        wakes
    }
}

/// Reports when it drops, to observe that work or a `done` is gone.
struct OnDrop(mpsc::Sender<()>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

fn on_drop() -> (OnDrop, mpsc::Receiver<()>) {
    let (dropped, drops) = mpsc::channel();
    (OnDrop(dropped), drops)
}

#[test]
fn handles_cross_threads_as_documented() {
    fn shared<T: Send + Sync + Clone>() {}
    shared::<Backend>();
    shared::<Emitter<State>>();
}

#[test]
fn work_runs_in_the_app_and_done_runs_on_the_ui_thread() {
    let mut s = State::new();
    let ui = thread::current().id();
    let not_send = Rc::new(Cell::new(0));
    let seen = Rc::clone(&not_send);

    s.bridge.call(
        async move {
            assert_ne!(thread::current().id(), ui);
            laravel::config().app.name.clone()
        },
        move |s, name| {
            assert_eq!(thread::current().id(), ui);
            seen.set(1);
            s.log(name);
        },
    );
    assert_eq!(s.bridge.pending(), 1);
    s.settle();

    assert_eq!(s.log, ["Nimbus"]);
    assert_eq!(not_send.get(), 1);
    assert_eq!(s.bridge.pending(), 0);
    assert!(!s.drain(), "nothing is left to run");
}

#[test]
fn updates_apply_in_the_order_they_land() {
    let mut s = State::new();
    let emitter = s.bridge.emitter();
    s.bridge.call(
        async move {
            for n in 0..100 {
                emitter.emit(move |s| s.log(n.to_string()));
            }
        },
        |s, ()| s.log("done"),
    );
    s.settle();

    let expected: Vec<_> = (0..100)
        .map(|n| n.to_string())
        .chain(["done".into()])
        .collect();
    assert_eq!(s.log, expected);
}

#[test]
fn dropping_a_call_does_not_cancel_it() {
    let mut s = State::new();
    drop(s.bridge.call(async {}, |s, ()| s.log("ran")));
    s.settle();
    assert_eq!(s.log, ["ran"]);
}

#[test]
fn a_newer_latest_call_replaces_a_running_one() {
    let mut s = State::new();
    let (guard, dropped) = on_drop();
    let old = s.bridge.latest(
        "search",
        async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        },
        |s, ()| s.log("old"),
    );
    let other = s.bridge.latest("other", async {}, |s, ()| s.log("other"));
    let new = s
        .bridge
        .latest("search".to_owned(), async {}, |s, ()| s.log("new"));

    assert!(old.is_finished());
    assert_eq!(s.bridge.pending(), 2);
    dropped
        .recv_timeout(LONG)
        .expect("the old work was aborted");
    s.settle();

    s.log.sort();
    assert_eq!(s.log, ["new", "other"]);
    assert!(new.is_finished() && other.is_finished());
}

#[test]
fn a_newer_latest_call_replaces_an_answer_that_landed() {
    let mut s = State::new();
    let wakes = s.wakes();
    s.bridge.latest("search", async {}, |s, ()| s.log("old"));
    wakes.recv_timeout(LONG).unwrap();
    s.bridge.latest("search", async {}, |s, ()| s.log("new"));
    s.settle();
    assert_eq!(s.log, ["new"]);
}

#[test]
fn an_old_call_does_not_release_the_key_of_a_newer_one() {
    let mut s = State::new();
    let old = s.bridge.latest("key", async {}, |s, ()| s.log("old"));
    s.settle();
    s.bridge
        .latest("key", std::future::pending::<()>(), |s, ()| s.log("new"));
    old.abort();
    assert_eq!(s.bridge.pending(), 1);
    s.bridge.cancel("key");
    assert_eq!(s.bridge.pending(), 0);
}

#[test]
fn abort_drops_done_even_after_the_answer_landed() {
    let mut s = State::new();
    let wakes = s.wakes();
    let (guard, dropped) = on_drop();
    let call = s.bridge.call(async {}, move |s, ()| {
        let _guard = guard;
        s.log("ran");
    });
    wakes.recv_timeout(LONG).unwrap();
    assert!(!call.is_finished(), "it landed but hasn't been drained");

    call.abort();
    dropped.try_recv().expect("`done` drops right away");
    assert!(call.is_finished());
    assert_eq!(s.bridge.pending(), 0);
    assert!(!s.drain());
    assert!(s.log.is_empty());
    call.abort();
}

#[test]
fn cancel_drops_the_pending_call_under_its_key() {
    let mut s = State::new();
    s.bridge
        .latest("a", std::future::pending::<()>(), |s, ()| s.log("a"));
    s.bridge
        .debounce("b", Duration::ZERO, async {}, |s, ()| s.log("b"));
    s.bridge.cancel("a");
    s.bridge.cancel("unknown");
    s.settle();
    assert_eq!(s.log, ["b"]);
}

#[test]
fn debounce_runs_once_after_the_quiet_period() {
    let mut s = State::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let delay = Duration::from_millis(200);
    let mut last = Instant::now();
    for n in 0..5 {
        let runs = Arc::clone(&runs);
        last = Instant::now();
        s.bridge.debounce(
            "save",
            delay,
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                n
            },
            |s, n| s.log(n.to_string()),
        );
        assert_eq!(s.bridge.pending(), 1);
    }
    s.settle();

    assert!(last.elapsed() >= delay);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(s.log, ["4"]);
}

#[test]
fn work_that_panics_is_logged_and_released() {
    static LOGS: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    struct Logs;
    impl std::io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            LOGS.lock().unwrap().write(bytes)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    tracing_subscriber::fmt().with_writer(|| Logs).init();

    let mut s = State::new();
    let call = s.bridge.latest(
        "key",
        async {
            tokio::task::yield_now().await;
            panic!("the disk is on fire");
        },
        |s, ()| s.log("unreachable"),
    );
    s.settle();
    assert!(call.is_finished());
    assert!(s.log.is_empty());

    let logs = String::from_utf8(LOGS.lock().unwrap().clone()).unwrap();
    assert!(
        logs.contains("ERROR") && logs.contains("the disk is on fire"),
        "{logs}"
    );

    s.bridge.latest("key", async {}, |s, ()| s.log("next"));
    s.settle();
    assert_eq!(s.log, ["next"]);
}

#[test]
fn a_panic_alone_does_not_count_as_a_change() {
    let mut s = State::new();
    let wakes = s.wakes();
    s.bridge
        .call(async { panic!("expected by the test") }, |_, ()| {});
    wakes.recv_timeout(LONG).unwrap();
    assert!(!s.drain());
    assert_eq!(s.bridge.pending(), 0);
}

#[test]
fn closures_may_use_the_bridge_while_draining() {
    let mut s = State::new();
    s.bridge.emitter().emit(|s| {
        s.bridge.call(async {}, |s, ()| {
            s.log("first");
            let stuck = s
                .bridge
                .call(std::future::pending::<()>(), |s, ()| s.log("stuck"));
            stuck.abort();
            s.bridge.latest("key", async {}, |s, ()| s.log("replaced"));
            s.bridge.latest("key", async {}, |s, ()| s.log("second"));
        });
    });
    assert!(s.drain());
    s.settle();
    assert_eq!(s.log, ["first", "second"]);
}

#[test]
fn a_dropped_done_may_use_the_bridge() {
    struct AbortOnDrop(rune_laravel::Call);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    let s = State::new();
    let inner = AbortOnDrop(s.bridge.call(std::future::pending::<()>(), |_, ()| {}));
    let outer = s
        .bridge
        .call(std::future::pending::<()>(), move |_, ()| drop(inner));
    outer.abort();
    assert_eq!(s.bridge.pending(), 0);
}

#[test]
fn what_lands_during_a_drain_waits_for_the_next() {
    fn chatty(s: &mut State) {
        s.log("tick");
        s.bridge.emitter().emit(chatty);
    }

    let mut s = State::new();
    let wakes = s.wakes();
    s.bridge.emitter().emit(chatty);
    assert!(s.drain());
    assert_eq!(s.log.len(), 1);
    assert_eq!(
        wakes.try_iter().count(),
        2,
        "the update that waits wakes the UI again"
    );
    assert!(s.drain());
    assert_eq!(s.log.len(), 2);
}

#[test]
fn wakes_once_per_batch() {
    let mut s = State::new();
    let emitter = s.bridge.emitter();
    let wakes = s.wakes();
    assert_eq!(wakes.try_iter().count(), 0, "nothing is waiting");

    for _ in 0..2 {
        for _ in 0..10 {
            emitter.emit(|_| {});
        }
        assert_eq!(wakes.try_iter().count(), 1);
        assert!(s.drain());
        assert!(!s.drain());
    }
}

#[test]
fn attach_wakes_for_what_landed_before() {
    let s = State::new();
    s.bridge.emitter().emit(|_| {});
    assert_eq!(s.wakes().try_iter().count(), 1);
    assert_eq!(
        s.wakes().try_iter().count(),
        1,
        "a replacement waker hears about it too"
    );
}

#[test]
fn an_aborted_call_does_not_wake_the_ui() {
    let s = State::new();
    let wakes = s.wakes();
    let (guard, dropped) = on_drop();
    let call = s.bridge.call(
        async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        },
        |_, ()| {},
    );
    call.abort();
    dropped.recv_timeout(LONG).unwrap();
    assert!(wakes.recv_timeout(Duration::from_millis(50)).is_err());
}

#[test]
fn dropping_the_bridge_aborts_its_work_and_closes_emitters() {
    let s = State::new();
    let emitter = s.bridge.emitter();
    let (work, work_dropped) = on_drop();
    let (done, done_dropped) = on_drop();
    let (queued, queued_dropped) = on_drop();
    let call = s.bridge.call(
        async move {
            let _guard = work;
            std::future::pending::<()>().await;
        },
        move |_, ()| drop(done),
    );
    assert!(emitter.emit(move |_| drop(queued)));

    drop(s);
    done_dropped.try_recv().unwrap();
    queued_dropped.try_recv().unwrap();
    work_dropped
        .recv_timeout(LONG)
        .expect("the work was aborted");
    assert!(call.is_finished());
    assert!(!emitter.clone().emit(|_| {}));
}

#[test]
fn a_closure_may_replace_the_bridge() {
    let mut s = State::new();
    let emitter = s.bridge.emitter();
    emitter.emit(|s| *s = State::new());
    emitter.emit(|s| s.log("for the old state"));
    assert!(s.drain());
    assert!(!s.drain());
    assert!(s.log.is_empty());
    assert!(!emitter.emit(|_| {}));
}

#[test]
fn a_panicking_done_leaves_the_rest_queued() {
    let mut s = State::new();
    let emitter = s.bridge.emitter();
    emitter.emit(|_| panic!("expected by the test"));
    emitter.emit(|s| s.log("after"));
    assert!(catch_unwind(AssertUnwindSafe(|| s.drain())).is_err());
    assert!(s.drain());
    assert_eq!(s.log, ["after"]);
}

#[test]
fn settle_gives_up_after_its_timeout() {
    let mut s = State::new();
    let (answer, work) = oneshot::channel();
    s.bridge
        .call(async { work.await.unwrap() }, |s, line: &str| s.log(line));

    let timeout = Duration::from_millis(50);
    let started = Instant::now();
    assert!(!Bridge::settle(&mut s, |s| &s.bridge, timeout));
    assert!(started.elapsed() >= timeout);
    assert_eq!(s.bridge.pending(), 1);

    answer.send("late").unwrap();
    s.settle();
    assert_eq!(s.log, ["late"]);
}

#[test]
fn shutting_the_backend_down_releases_calls() {
    let backend = start();
    let mut s = State::on(backend.clone());
    s.bridge
        .call(std::future::pending::<()>(), |s, ()| s.log("unreachable"));
    backend.shutdown(LONG);
    s.settle();
    s.bridge.call(async {}, |s, ()| s.log("unreachable"));
    s.settle();
    assert!(s.log.is_empty());
}
