//! App-server-only observer: exports existing provenance without changing dispatch.
use std::sync::Arc;

use codex_app_server_protocol::ServerNotification;
use codex_app_server_protocol::ToolCallOriginNotification;
use codex_extension_api::ToolLifecycleContributor;
use codex_extension_api::ToolLifecycleFuture;
use codex_extension_api::ToolStartInput;
use codex_protocol::ThreadId;

use crate::outgoing_message::OutgoingMessageSender;
use crate::outgoing_message::ThreadScopedOutgoingMessageSender;
use crate::thread_state::ThreadStateManager;

pub(crate) struct ToolOriginObserver {
    outgoing: Arc<OutgoingMessageSender>,
    threads: ThreadStateManager,
}

impl ToolOriginObserver {
    pub(crate) fn new(outgoing: Arc<OutgoingMessageSender>, threads: ThreadStateManager) -> Self {
        Self { outgoing, threads }
    }

    async fn send_origin(&self, notification: ToolCallOriginNotification) {
        let Ok(thread_id) = ThreadId::from_string(&notification.thread_id) else {
            tracing::warn!("tool origin observer received an invalid thread identity");
            return;
        };
        let connections = self.threads.subscribed_connection_ids(thread_id).await;
        // The scoped sender deliberately drops notifications for zero subscribers;
        // passing an empty list to the raw sender would broadcast instead.
        let outgoing = ThreadScopedOutgoingMessageSender::new(
            Arc::clone(&self.outgoing),
            connections,
            thread_id,
        );
        outgoing
            .send_server_notification(ServerNotification::ToolCallOrigin(notification))
            .await;
    }
}

impl ToolLifecycleContributor for ToolOriginObserver {
    fn on_tool_start<'a>(&'a self, input: ToolStartInput<'a>) -> ToolLifecycleFuture<'a> {
        let notification = ToolCallOriginNotification {
            thread_id: input.thread_store.level_id().to_owned(),
            turn_id: input.turn_id.to_owned(),
            call_id: input.call_id.to_owned(),
            origin_item_id: input.originating_item_id.map(ToString::to_string),
        };
        Box::pin(async move { self.send_origin(notification).await })
    }
}

#[cfg(test)]
mod tests {
    use codex_analytics::AnalyticsEventsClient;
    use tokio::sync::mpsc;

    use crate::outgoing_message::ConnectionId;
    use crate::outgoing_message::OutgoingEnvelope;
    use crate::outgoing_message::OutgoingMessage;
    use crate::thread_state::ConnectionCapabilities;

    use super::*;

    fn notification(thread: ThreadId, origin: Option<&str>) -> ToolCallOriginNotification {
        ToolCallOriginNotification {
            thread_id: thread.to_string(),
            turn_id: "turn-1".into(),
            call_id: "exec-child".into(),
            origin_item_id: origin.map(str::to_owned),
        }
    }

    #[tokio::test]
    async fn tool_origin_targets_only_subscribed_connections_and_keeps_null() {
        let (tx, mut rx) = mpsc::channel(4);
        let sender = Arc::new(OutgoingMessageSender::new(
            tx,
            AnalyticsEventsClient::disabled(),
        ));
        let threads = ThreadStateManager::new();
        let thread = ThreadId::new();
        let other = ThreadId::new();
        for (connection, owner) in [
            (ConnectionId(1), thread),
            (ConnectionId(2), other),
            (ConnectionId(3), thread),
        ] {
            threads
                .connection_initialized(connection, ConnectionCapabilities::default())
                .await;
            assert!(
                threads
                    .try_add_connection_to_thread(owner, connection)
                    .await
            );
        }
        let observer = ToolOriginObserver::new(sender, threads);
        for origin in [Some("item-exec"), None] {
            let expected = notification(thread, origin);
            observer.send_origin(expected.clone()).await;
            let mut recipients = Vec::new();
            for _ in 0..2 {
                let OutgoingEnvelope::ToConnection {
                    connection_id,
                    message,
                    ..
                } = rx.recv().await.unwrap()
                else {
                    panic!("origin must never be broadcast");
                };
                recipients.push(connection_id);
                let OutgoingMessage::AppServerNotification(envelope) = message else {
                    panic!("notification expected")
                };
                let ServerNotification::ToolCallOrigin(actual) = envelope.notification else {
                    panic!("tool origin expected")
                };
                assert_eq!(actual, expected);
            }
            assert!(recipients.contains(&ConnectionId(1)) && recipients.contains(&ConnectionId(3)));
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn tool_origin_without_subscribers_does_not_broadcast_or_wait() {
        let (tx, mut rx) = mpsc::channel(1);
        let observer = ToolOriginObserver::new(
            Arc::new(OutgoingMessageSender::new(
                tx,
                AnalyticsEventsClient::disabled(),
            )),
            ThreadStateManager::new(),
        );
        observer
            .send_origin(notification(ThreadId::new(), Some("item")))
            .await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn tool_origin_queue_wait_is_cancel_safe_and_closed_queue_returns() {
        let (tx, mut rx) = mpsc::channel(1);
        let threads = ThreadStateManager::new();
        let thread = ThreadId::new();
        threads
            .connection_initialized(ConnectionId(1), ConnectionCapabilities::default())
            .await;
        assert!(
            threads
                .try_add_connection_to_thread(thread, ConnectionId(1))
                .await
        );
        let observer = ToolOriginObserver::new(
            Arc::new(OutgoingMessageSender::new(
                tx,
                AnalyticsEventsClient::disabled(),
            )),
            threads,
        );
        observer
            .send_origin(notification(thread, Some("first")))
            .await;
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                observer.send_origin(notification(thread, Some("cancelled")))
            )
            .await
            .is_err()
        );
        let _ = rx.recv().await.unwrap();
        assert!(rx.try_recv().is_err());
        observer
            .send_origin(notification(thread, Some("after-drain")))
            .await;
        let _ = rx.recv().await.unwrap();
        drop(rx);
        observer
            .send_origin(notification(thread, Some("disconnected")))
            .await;
    }
}
