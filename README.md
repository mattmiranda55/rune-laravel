# rune-laravel

Run a [Laravel for Rust](https://github.com/laravel/rust-framework) application behind a [Rune](https://github.com/anomalyco/rune) desktop UI, on macOS, Windows and Linux.

- `Backend` boots the application on its own tokio runtime. Config, models, the HTTP client and the other Laravel helpers work in anything you run on it.
- `Bridge` lives in your UI state. It sends work to the backend and applies the answers on the UI thread.
- `Emitter` lets backend code push updates into the UI: log lines, progress, events.

## Install

Rune is a git dependency, so this crate is too. Pin both, with the same Rune revision this crate uses, or Cargo builds two incompatible copies of Rune:

```toml
[dependencies]
laravel-rust = { version = "0.4", default-features = false } # plus the features you need
rune = { git = "https://github.com/anomalyco/rune", rev = "853ea709c1686806f5f3b7a5880ce0e8cf370fe0" }
rune-laravel = { git = "https://github.com/mattmiranda55/rune-laravel", rev = "<commit>" }
```

It needs Rust 1.99.1.

## Example

```rust,no_run
use std::time::Duration;

use laravel::Application;
use rune::{AppSpec, Cx, El, text};
use rune_laravel::{Backend, Bridge, StartError};

struct State {
    bridge: Bridge<State>,
    label: String,
}

fn view(s: &State, _: &mut Cx<State>) -> El {
    text(s.label.clone()).on_press(|s: &mut State| {
        s.bridge.call(
            async { laravel::config().app.name.clone() }, // on the backend
            |s, name| s.label = name,                     // on the UI thread
        );
    })
}

fn main() -> Result<(), StartError> {
    let backend = Backend::start(Application::configure())?;
    let state = State { bridge: Bridge::new(backend.clone()), label: "Press me".into() };

    AppSpec {
        setup: Some(|s: &mut State, waker| s.bridge.attach(waker)),
        poll: Some(|s, _, _| Bridge::drain(s, |s| &s.bridge)),
        ..AppSpec::without_init("Example", (360.0, 240.0), view)
    }
    .with_state(state)
    .run();

    backend.shutdown(Duration::from_secs(1));
    Ok(())
}
```

[`examples/counter.rs`](https://github.com/mattmiranda55/rune-laravel/blob/main/examples/counter.rs) adds an emitter and a debounced call: `cargo run --example counter`.

## Calls

| Method | Use it for |
| --- | --- |
| `call(work, done)` | One request, one answer. |
| `latest(key, work, done)` | A newer call under `key` replaces the older one, such as when the selection changes. |
| `debounce(key, delay, work, done)` | `latest` after a quiet period: searches and saves while someone types. |
| `cancel(key)` | Drops the pending `latest` or `debounce` call under `key`. |
| `emitter()` | Backend code that has something to say more than once. |

Each call returns a `Call` with `abort()` and `is_finished()`. Dropping it doesn't cancel the work.

If `work` panics, the panic is logged with `tracing::error!`, the call stops being pending, and `done` never runs. Return a `Result` from `work` to show failures.

`Backend` doesn't install a logger. To see these errors and Laravel's own logs, keep the guard from `backend.app().init_logging()` in `main`.

## Threading rules

- The UI thread owns the state, the `Bridge` and each `Call`. `done` runs there, so it can hold values that aren't `Send`.
- `work` and its output cross threads, so they must be `Send + 'static`. Clone what `work` needs out of the state first.
- Never block the UI thread: `Backend::block_on` and `Bridge::settle` are for `main` and tests.
- Inside `work`, move blocking code to `laravel::task::spawn_blocking`, and start side work with `laravel::task::spawn` to keep the application's context.
- Aborting stops async work at its next `.await`. Blocking work that has started runs to its end, and its answer is ignored.
- Updates apply in the order they land. What lands during a drain waits for the next frame, so a busy emitter can't starve the UI.
- Dropping the `Bridge` aborts its calls, and `Emitter::emit` then returns false.
- `Backend::shutdown` doesn't wait for async work. Finish a last save with `block_on` first.

## Testing

`Bridge::settle` waits for pending calls without a window:

```rust,ignore
let backend = Backend::start(Application::configure().for_testing(env!("CARGO_MANIFEST_DIR")))?;
let mut state = State::new(backend);
state.search("ada");
assert!(Bridge::settle(&mut state, |s| &s.bridge, Duration::from_secs(5)));
```

[`tests/rune.rs`](https://github.com/mattmiranda55/rune-laravel/blob/main/tests/rune.rs) drives a whole app through Rune's headless runtime.

## License

[MIT](https://github.com/mattmiranda55/rune-laravel/blob/main/LICENSE)
