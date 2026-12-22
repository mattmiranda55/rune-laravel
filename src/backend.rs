use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use laravel::Application;
use laravel::foundation::{ApplicationBuilder, StartupError};
use tokio::runtime::{Handle, Runtime};

/// Work started by [`Backend::spawn`]: tokio's `JoinHandle`, as `laravel::task::spawn` returns.
///
/// Await it for the output. A panic comes back as its error. Dropping it doesn't stop the work.
pub type Task<T> = tokio::task::JoinHandle<T>;

/// Why [`Backend::start`] failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// The operating system refused the runtime's threads or I/O driver.
    #[error("the async runtime couldn't start: {0}")]
    Runtime(#[from] std::io::Error),
    /// The application is misconfigured.
    #[error("the application couldn't be created: {0}")]
    Create(#[from] StartupError),
    /// A service provider or `booted` callback failed.
    #[error("the application couldn't boot: {0:#}")]
    Boot(laravel::Error),
}

/// The booted Laravel application on its own multi-thread tokio runtime. Cheap to clone.
///
/// The runtime stops at [`shutdown`](Self::shutdown), or without waiting when the last clone drops.
#[derive(Clone)]
pub struct Backend {
    inner: Arc<Inner>,
}

struct Inner {
    app: Application,
    handle: Handle,
    runtime: Mutex<Option<Runtime>>,
}

impl Inner {
    fn take_runtime(&self) -> Option<Runtime> {
        self.runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // The last clone may drop on the UI thread or inside a task; neither may block.
        if let Some(runtime) = self.take_runtime() {
            runtime.shutdown_background();
        }
    }
}

impl Backend {
    /// Creates and boots the application, blocking until it's ready.
    ///
    /// Call it from a plain `fn main`. It panics inside another tokio runtime, so not under
    /// `#[tokio::main]`.
    ///
    /// # Errors
    ///
    /// Fails when the runtime can't start or the application can't be created or booted.
    pub fn start(builder: ApplicationBuilder) -> Result<Self, StartError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("laravel")
            .build()?;
        let app = runtime.block_on(async {
            let app = builder.try_create()?;
            app.boot().await.map_err(StartError::Boot)?;
            Ok::<_, StartError>(app)
        })?;

        Ok(Self {
            inner: Arc::new(Inner {
                app,
                handle: runtime.handle().clone(),
                runtime: Mutex::new(Some(runtime)),
            }),
        })
    }

    /// The application.
    #[must_use]
    pub fn app(&self) -> &Application {
        &self.inner.app
    }

    /// Runs `work` in the application's scope and blocks until it finishes.
    ///
    /// For `main` and tests. Never call it on the UI thread while the app runs, since the window
    /// freezes, or from backend work, where it panics.
    pub fn block_on<T>(&self, work: impl Future<Output = T>) -> T {
        self.inner
            .handle
            .block_on(self.app().scope(async || work.await))
    }

    /// Starts `work` in the application's scope, so `laravel::config()`, models and the HTTP
    /// client work inside it.
    ///
    /// After [`shutdown`](Self::shutdown) the work never runs, and the task resolves to an error.
    pub fn spawn<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Task<T> {
        let app = self.app().clone();
        self.spawn_bare(async move { app.scope(async || work.await).await })
    }

    /// Starts `work` without the application's scope.
    pub(crate) fn spawn_bare<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Task<T> {
        self.inner.handle.spawn(work)
    }

    /// Stops the runtime for every clone, waiting up to `timeout` for `spawn_blocking` work.
    ///
    /// Async work is dropped at its next `.await`. To finish a last save, [`block_on`](Self::block_on)
    /// it first. Call this after `rune` returns, never from backend work.
    pub fn shutdown(self, timeout: Duration) {
        if let Some(runtime) = self.inner.take_runtime() {
            runtime.shutdown_timeout(timeout);
        }
    }
}
