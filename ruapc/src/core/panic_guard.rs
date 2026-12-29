use futures_util::{FutureExt as _, TryFutureExt as _};

use crate::{Error, ErrorKind};

#[cold]
fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        return (*s).to_owned();
    }
    if let Some(s) = payload.downcast_ref::<String>() {
        return s.clone();
    }
    // A panic_any value can itself panic on drop. Contain that unwind too,
    // without recursively dropping arbitrary panic payloads on the worker.
    if let Err(nested) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload))) {
        std::mem::forget(nested);
    }
    "unknown panic payload".to_owned()
}

/// Convert panics in middleware or the handler into a reply before the client times out.
pub(super) fn catch_handler_panic<F: Future>(
    fut: F,
) -> impl Future<Output = std::result::Result<F::Output, Error>> {
    // `AssertUnwindSafe` is appropriate here: the future is dropped on
    // panic, and the surrounding context only holds `Arc`s and channel
    // handles whose invariants do not depend on the handler completing.
    std::panic::AssertUnwindSafe(fut)
        .catch_unwind()
        .map_err(|panic| {
            let msg = panic_message(panic);
            tracing::error!("service handler panicked: {msg}");
            Error::new(
                ErrorKind::HandlerPanic,
                format!("service handler panicked: {msg}"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_catch_handler_panic_ok() {
        let result = catch_handler_panic(async { 42 }).await;
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test]
    async fn test_catch_handler_panic_str() {
        let result = catch_handler_panic(async { panic!("boom") }).await;
        let err = result.unwrap_err();
        assert_eq!(err.kind, ErrorKind::HandlerPanic);
        assert!(err.msg.contains("boom"));
    }

    #[tokio::test]
    async fn test_catch_handler_panic_string() {
        let value = 7;
        let result = catch_handler_panic(async move {
            assert_eq!(value, 8, "value mismatch");
        })
        .await;
        let err = result.unwrap_err();
        assert_eq!(err.kind, ErrorKind::HandlerPanic);
        assert!(err.msg.contains("value mismatch"));
    }

    #[tokio::test]
    async fn panic_payload_with_panicking_destructor_still_produces_a_reply() {
        struct PanicsOnDrop;
        impl Drop for PanicsOnDrop {
            fn drop(&mut self) {
                panic!("panic payload destructor");
            }
        }
        let error = catch_handler_panic(async { std::panic::panic_any(PanicsOnDrop) })
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::HandlerPanic);
        assert!(error.msg.contains("unknown panic payload"));
    }
}
