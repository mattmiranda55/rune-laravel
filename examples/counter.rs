//! A counter kept in Laravel's cache, with a debounced save and a clock pushed by the backend.
//! `cargo run --example counter`

use std::time::Duration;

use laravel::time::ToSpan as _;
use laravel::{Application, cache};
use rune::tok::{self, type_};
use rune::{AppSpec, Cx, El, col, row, text};
use rune_laravel::{Backend, Bridge};

struct State {
    bridge: Bridge<State>,
    count: i64,
    saved: Option<i64>,
    seconds: u64,
}

impl State {
    fn new(backend: Backend) -> Self {
        let bridge = Bridge::new(backend);
        let clock = bridge.emitter();
        bridge.backend().spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if !clock.emit(|s: &mut State| s.seconds += 1) {
                    break; // The window is gone.
                }
            }
        });

        Self {
            bridge,
            count: 0,
            saved: None,
            seconds: 0,
        }
    }

    fn add(&mut self, by: i64) {
        self.count += by;
        self.saved = None;

        let count = self.count;
        self.bridge.debounce(
            "save",
            Duration::from_millis(500),
            async move { cache::put("count", count, 1.day()).await.map(|()| count) },
            |s, saved| match saved {
                Ok(count) => s.saved = Some(count),
                Err(error) => eprintln!("the count wasn't saved: {error:#}"),
            },
        );
    }
}

fn view(s: &State, cx: &mut Cx<State>) -> El {
    let dark = cx.system_dark();
    let theme = tok::theme(dark);
    let button = |label: &'static str, by: i64| {
        text(label)
            .key(label)
            .font(type_::TITLE)
            .color(tok::accent(0, dark))
            .on_press(move |s: &mut State| s.add(by))
    };
    let status = match s.saved {
        Some(count) => format!("Saved {count}"),
        None if s.bridge.pending() > 0 => "Saving…".to_owned(),
        None => "Press + or −".to_owned(),
    };

    col()
        .w_full()
        .h_full()
        .center()
        .gap(16.0)
        .fill(theme.bg)
        .child(
            row()
                .gap(24.0)
                .center_y()
                .child(button("−", -1))
                .child(
                    text(s.count.to_string())
                        .font(type_::TITLE)
                        .color(theme.text),
                )
                .child(button("+", 1)),
        )
        .child(text(status).font(type_::BODY).color(theme.text_secondary))
        .child(
            text(format!("Open for {} s", s.seconds))
                .font(type_::LABEL)
                .color(theme.text_secondary),
        )
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend = Backend::start(Application::configure().with_env("CACHE_STORE", "memory"))?;
    let state = State::new(backend.clone());

    AppSpec {
        setup: Some(|s: &mut State, waker| s.bridge.attach(waker)),
        poll: Some(|s, _, _| Bridge::drain(s, |s| &s.bridge)),
        ..AppSpec::without_init("Counter", (360.0, 220.0), view)
    }
    .with_state(state)
    .run();

    backend.shutdown(Duration::from_secs(1));
    Ok(())
}
