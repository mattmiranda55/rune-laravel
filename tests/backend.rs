//! `Backend` with a real Laravel application.

use std::sync::mpsc;
use std::time::Duration;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use rune_laravel::{Backend, StartError};

const LONG: Duration = Duration::from_secs(10);

fn builder() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("APP_NAME", "Nimbus")
}

fn name() -> String {
    laravel::config().app.name.clone()
}

#[test]
fn work_runs_in_the_applications_scope() {
    let backend = Backend::start(builder()).unwrap();

    assert_eq!(backend.app().config().app.name, "Nimbus");
    assert_eq!(backend.block_on(async { name() }), "Nimbus");
    assert_eq!(
        backend.block_on(backend.spawn(async { name() })).unwrap(),
        "Nimbus"
    );

    let nested = backend.spawn(async {
        let task = laravel::task::spawn(async { name() }).await.unwrap();
        let blocking = laravel::task::spawn_blocking(name).await.unwrap();
        (task, blocking)
    });
    assert_eq!(
        backend.block_on(nested).unwrap(),
        ("Nimbus".into(), "Nimbus".into())
    );
}

#[test]
fn block_on_takes_work_that_borrows_and_is_not_send() {
    let backend = Backend::start(builder()).unwrap();
    let local = std::rc::Rc::new(3);
    assert_eq!(backend.block_on(async { *local + 1 }), 4);
}

#[test]
fn a_misconfigured_application_does_not_start() {
    let result = Backend::start(builder().with_env("APP_DEBUG", "maybe"));
    assert!(matches!(result.err(), Some(StartError::Create(_))));
}

#[test]
fn a_failed_boot_is_an_error() {
    let failing = builder().booted(|_| async { Err::<(), _>(laravel::abort(500)) });
    let error = Backend::start(failing).err().unwrap();
    assert!(matches!(error, StartError::Boot(_)), "{error}");
}

#[test]
fn a_panic_comes_back_through_the_task() {
    let backend = Backend::start(builder()).unwrap();
    let task = backend.spawn(async { panic!("expected by the test") });
    assert!(backend.block_on(task).unwrap_err().is_panic());
}

#[test]
fn shutdown_stops_every_clone() {
    let backend = Backend::start(builder()).unwrap();
    let clone = backend.clone();
    let running = backend.spawn(std::future::pending::<()>());

    backend.shutdown(LONG);

    assert!(running.is_finished());
    assert!(clone.spawn(async {}).is_finished());
    clone.shutdown(LONG);
}

#[test]
fn the_last_clone_may_drop_inside_a_task() {
    let backend = Backend::start(builder()).unwrap();
    let clone = backend.clone();
    let (go, wait) = tokio::sync::oneshot::channel::<()>();
    let (report, dropped) = mpsc::channel();
    backend.spawn(async move {
        wait.await.unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(clone)));
        report.send(result.is_ok()).unwrap();
    });

    drop(backend);
    go.send(()).unwrap();
    assert!(dropped.recv_timeout(LONG).unwrap());
}
