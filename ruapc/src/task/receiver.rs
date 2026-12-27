use tokio::sync::oneshot;

use crate::{Error, ErrorKind, Message, Result, WaiterCleaner};

/// Internal receiver for RPC response messages.
///
/// The receiver is used internally to wait for responses from remote services.
/// It wraps a oneshot channel and handles automatic cleanup of waiter entries.
pub(crate) struct Receiver<'a, T = Message> {
    response: oneshot::Receiver<Result<T>>,
    cleanup: WaiterCleaner<'a>,
}

impl<'a, T> Receiver<'a, T> {
    pub(crate) fn new(response: oneshot::Receiver<Result<T>>, cleanup: WaiterCleaner<'a>) -> Self {
        Self { response, cleanup }
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn disarm(self) {
        self.cleanup.disarm();
    }

    /// Receives the response, including a possible shared receipt on daemon calls.
    ///
    /// This method waits for a response to arrive through the channel.
    /// Once notified, the cleanup guard releases its waiter owner without
    /// removing the entry again; the posting or failure path already removed it.
    pub(crate) async fn recv(self) -> Result<T> {
        let Self { response, cleanup } = self;
        // The entry has already been removed by post, eager failure or the
        // expiry sweep. Cancellation before this await resolves instead
        // drops `cleanup` and removes the still-pending entry.
        let result = response
            .await
            .unwrap_or_else(|_| Err(Error::kind(ErrorKind::Timeout)));
        cleanup.disarm();
        result
    }
}

#[cfg(test)]
mod tests {
    use crate::{Message, Waiter};

    #[tokio::test]
    async fn test_receiver_receives_message() {
        let waiter = std::sync::Arc::new(Waiter::default());
        let (msgid, rx) = waiter.alloc(std::time::Duration::from_secs(30));

        let w = waiter.clone();
        tokio::spawn(async move {
            let mut msg = Message::default();
            msg.meta.method = "ping".into();
            w.post(msgid, None, msg);
        });

        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.meta.method, "ping");
    }

    #[tokio::test]
    async fn dropping_a_receiver_before_or_during_poll_removes_the_waiter() {
        let waiter = Waiter::default();
        let (id, receiver) = waiter.alloc(std::time::Duration::from_secs(30));
        assert!(waiter.contains_message_id(id));
        drop(receiver);
        assert!(!waiter.contains_message_id(id));
        let (id, receiver) = waiter.alloc(std::time::Duration::from_secs(30));
        let mut receiving = Box::pin(receiver.recv());
        assert!(futures_util::poll!(receiving.as_mut()).is_pending());
        drop(receiving);
        assert!(!waiter.contains_message_id(id));
    }
}
