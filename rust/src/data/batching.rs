use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{Stream, StreamExt};
use tokio::sync::mpsc;

use crate::core::clock::Clock;
use crate::core::errors::{ArgusError, ArgusResult};

/// Groups an async stream into batches of up to `max_size` items.
pub fn batch_async<S, T>(
    stream: S,
    max_size: usize,
) -> ArgusResult<Pin<Box<dyn Stream<Item = Vec<T>> + Send>>>
where
    S: Stream<Item = T> + Send + 'static,
    T: Send + 'static,
{
    if max_size < 1 {
        return Err(ArgusError::configuration("max_size must be >= 1"));
    }
    let (tx, rx) = mpsc::channel::<Vec<T>>(4);
    tokio::spawn(async move {
        let mut s = Box::pin(stream);
        let mut batch = Vec::with_capacity(max_size);
        while let Some(item) = s.next().await {
            batch.push(item);
            if batch.len() >= max_size {
                let full = std::mem::replace(&mut batch, Vec::with_capacity(max_size));
                if tx.send(full).await.is_err() {
                    return;
                }
            }
        }
        if !batch.is_empty() {
            let _ = tx.send(batch).await;
        }
    });

    let out =
        futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|b| (b, rx)) });
    Ok(Box::pin(out))
}

/// Groups an async stream into batches bounded by `max_size` OR `max_wait_seconds` since
/// the first buffered item, avoiding timer churn when the stream is idle.
pub fn windowed_batch_async<S, T>(
    stream: S,
    max_size: usize,
    max_wait_seconds: f64,
    clock: Arc<dyn Clock>,
) -> ArgusResult<Pin<Box<dyn Stream<Item = Vec<T>> + Send>>>
where
    S: Stream<Item = T> + Send + 'static,
    T: Send + 'static,
{
    if max_size < 1 {
        return Err(ArgusError::configuration("max_size must be >= 1"));
    }
    if !max_wait_seconds.is_finite() || max_wait_seconds <= 0.0 {
        return Err(ArgusError::configuration(
            "max_wait_seconds must be a finite number > 0",
        ));
    }

    let (tx, rx) = mpsc::channel::<Vec<T>>(4);
    tokio::spawn(async move {
        let mut s = Box::pin(stream);
        let mut batch: Vec<T> = Vec::with_capacity(max_size);
        let mut batch_deadline: Option<f64> = None;

        loop {
            if batch_deadline.is_none() {
                match s.next().await {
                    None => break,
                    Some(item) => {
                        batch.push(item);
                        if batch.len() >= max_size {
                            let full = std::mem::replace(&mut batch, Vec::with_capacity(max_size));
                            if tx.send(full).await.is_err() {
                                return;
                            }
                        } else {
                            batch_deadline = Some(clock.monotonic() + max_wait_seconds);
                        }
                    }
                }
                continue;
            }

            let deadline = batch_deadline.expect("checked");
            let remaining = (deadline - clock.monotonic()).max(0.0);
            let sleep_fut = async {
                if clock.supports_virtual_timers() {
                    clock.sleep(remaining).await;
                } else {
                    tokio::time::sleep(Duration::from_secs_f64(remaining)).await;
                }
            };

            tokio::select! {
                biased;
                maybe_item = s.next() => {
                    match maybe_item {
                        None => break,
                        Some(item) => {
                            batch.push(item);
                            if batch.len() >= max_size {
                                let full = std::mem::replace(&mut batch, Vec::with_capacity(max_size));
                                batch_deadline = None;
                                if tx.send(full).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
                () = sleep_fut => {
                    if !batch.is_empty() {
                        let flushed = std::mem::replace(&mut batch, Vec::with_capacity(max_size));
                        if tx.send(flushed).await.is_err() {
                            return;
                        }
                    }
                    batch_deadline = None;
                }
            }
        }

        if !batch.is_empty() {
            let _ = tx.send(batch).await;
        }
    });

    let out =
        futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|b| (b, rx)) });
    Ok(Box::pin(out))
}
