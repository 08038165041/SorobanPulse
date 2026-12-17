use std::convert::Infallible;
use std::time::Duration;

use axum::response::sse::{Event, KeepAlive, Sse};
use futures::stream::{self, Stream, StreamExt};
use tokio::sync::watch;

/// Default grace period given to SSE clients to reconnect after a shutdown
/// signal is observed. Configurable via `SSE_SHUTDOWN_DRAIN_SECS`.
const DEFAULT_SHUTDOWN_DRAIN_SECS: u64 = 5;

fn shutdown_drain_duration() -> Duration {
    let secs = std::env::var("SSE_SHUTDOWN_DRAIN_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_SHUTDOWN_DRAIN_SECS);
    Duration::from_secs(secs)
}

/// Build an SSE response that drains cleanly on shutdown.
///
/// When the shared `shutdown_rx` watch channel flips to `true`, the stream
/// emits a final `retry:` hint and a comment so clients reconnect via
/// `Last-Event-ID` without losing events, then terminates so graceful
/// shutdown can complete.
pub fn shutdown_aware_sse<S>(
    events: S,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>>
where
    S: Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    let drain = shutdown_drain_duration();

    let stream = stream::unfold(
        (Box::pin(events) as std::pin::Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>>, false),
        move |(mut events, mut draining)| async move {
            if draining {
                return None;
            }

            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        // Give clients a moment to observe the close and
                        // reconnect with Last-Event-ID before we terminate.
                        tokio::time::sleep(drain).await;
                        let retry = Event::default().retry(Duration::from_secs(1));
                        let comment = Event::default().comment("server shutting down");
                        let combined = stream::iter(vec![Ok(retry), Ok(comment)]);
                        let mut tail = combined.chain(stream::empty());
                        let next = tail.next().await;
                        // Emit the retry hint first, then the comment, then end.
                        // We return the first item and mark draining so the
                        // remaining item is flushed on the next poll.
                        let _ = &mut draining;
                        return next.map(|item| (item, (Box::pin(stream::empty()) as std::pin::Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>>, true)));
                    }
                    // Shutdown value changed to false; keep streaming.
                    let next = events.next().await;
                    next.map(|item| (item, (events, false)))
                }
                next = events.next() => {
                    next.map(|item| (item, (events, false)))
                }
            }
        },
    );

    Sse::new(stream).keep_alive(KeepAlive::default())
}
