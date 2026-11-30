//! Watching a component's status for errors it recovered from, which a test treats as failures unless it
//! expects them.

use std::sync::{Arc, Mutex};

use tokio::sync::watch;

/// Records what `recovering` finds in each status `status` takes.
pub fn track<T: Send + Sync + 'static>(
    mut status: watch::Receiver<T>,
    recovering: impl Fn(&T) -> Option<String> + Send + 'static,
) -> Arc<Mutex<Vec<String>>> {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = errors.clone();
    tokio::spawn(async move {
        loop {
            if let Some(error) = recovering(&status.borrow_and_update()) {
                seen.lock().unwrap().push(error);
            }
            if status.changed().await.is_err() {
                return;
            }
        }
    });

    errors
}

/// An error and its sources, `: `-separated.
pub fn report(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }

    text
}
