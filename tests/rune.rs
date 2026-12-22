//! A whole app in Rune's headless runtime: a press, the backend, the waker, `poll` and the view.

use std::time::{Duration, Instant};

use laravel::Application;
use rune::{AppSpec, Cx, El, Env, text};
use rune_laravel::{Backend, Bridge};

struct State {
    bridge: Bridge<State>,
    name: Option<String>,
}

fn view(s: &State, _: &mut Cx<State>) -> El {
    match &s.name {
        Some(name) => text(name.clone()).key("name"),
        None => text("Load").key("load").on_press(|s: &mut State| {
            s.bridge
                .call(async { laravel::config().app.name.clone() }, |s, name| {
                    s.name = Some(name);
                });
        }),
    }
}

#[test]
fn a_press_reaches_the_backend_and_the_answer_reaches_the_view() {
    let builder = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("APP_NAME", "Nimbus");
    let backend = Backend::start(builder).unwrap();
    let size = (200.0, 100.0);
    let mut rt = AppSpec {
        setup: Some(|s: &mut State, waker| s.bridge.attach(waker)),
        poll: Some(|s, _, _| Bridge::drain(s, |s| &s.bridge)),
        ..AppSpec::without_init("Test", size, view)
    }
    .with_state(State {
        bridge: Bridge::new(backend),
        name: None,
    })
    .headless_runtime(size, Env::default());

    rt.frame(0.0);
    assert!(rt.find("load").is_some());
    rt.click("load");

    let deadline = Instant::now() + Duration::from_secs(10);
    while rt.find("name").is_none() {
        assert!(
            Instant::now() < deadline,
            "the answer never reached the view"
        );
        std::thread::sleep(Duration::from_millis(5));
        rt.frame(1.0 / 60.0);
    }
    assert_eq!(rt.state.name.as_deref(), Some("Nimbus"));
    assert_eq!(rt.state.bridge.pending(), 0);
}
