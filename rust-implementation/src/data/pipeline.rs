use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::stream::{Stream, StreamExt};
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::core::errors::{ArgusError, ArgusResult};

type BoxFuture<T> = Pin<Box<dyn Future<Output = ArgusResult<T>> + Send>>;
type StageFn = Arc<
    dyn Fn(Box<dyn std::any::Any + Send>) -> BoxFuture<Box<dyn std::any::Any + Send>> + Send + Sync,
>;

struct StageDef {
    concurrency: usize,
    transform: StageFn,
}

/// Bounded multi-stage async pipeline with backpressure and abort-safe cancellation.
pub struct PipelineBuilder<In, Out = In> {
    buffer_size: usize,
    stages: Vec<StageDef>,
    _marker: std::marker::PhantomData<fn(In) -> Out>,
}

impl<In: Send + 'static> PipelineBuilder<In, In> {
    pub fn new(buffer_size: usize) -> ArgusResult<Self> {
        if buffer_size < 1 {
            return Err(ArgusError::configuration("buffer_size must be >= 1")
                .with_detail("buffer_size", json!(buffer_size)));
        }
        Ok(Self {
            buffer_size,
            stages: Vec::new(),
            _marker: std::marker::PhantomData,
        })
    }
}

impl<In: Send + 'static, Out: Send + 'static> PipelineBuilder<In, Out> {
    /// Appends an async transformation stage with bounded concurrency.
    pub fn map_stage<Next, F, Fut>(
        mut self,
        concurrency: usize,
        fn_op: F,
    ) -> ArgusResult<PipelineBuilder<In, Next>>
    where
        Next: Send + 'static,
        F: Fn(Out) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ArgusResult<Next>> + Send + 'static,
    {
        if concurrency < 1 {
            return Err(ArgusError::configuration("Stage concurrency must be >= 1")
                .with_detail("concurrency", json!(concurrency)));
        }
        let shared_fn = Arc::new(fn_op);
        let erased: StageFn = Arc::new(move |boxed| {
            let f = shared_fn.clone();
            Box::pin(async move {
                let typed = *boxed
                    .downcast::<Out>()
                    .map_err(|_| ArgusError::unknown("Pipeline stage input downcast failed"))?;
                let next = f(typed).await?;
                Ok(Box::new(next) as Box<dyn std::any::Any + Send>)
            })
        });
        self.stages.push(StageDef {
            concurrency,
            transform: erased,
        });
        Ok(PipelineBuilder {
            buffer_size: self.buffer_size,
            stages: self.stages,
            _marker: std::marker::PhantomData,
        })
    }

    /// Runs the pipeline over `source`, delivering outputs to `sink` (or collecting into a `Vec` when `sink` is `None`).
    pub async fn run<S, SinkFn, SinkFut>(
        self,
        source: S,
        sink: Option<SinkFn>,
    ) -> ArgusResult<Vec<Out>>
    where
        S: Stream<Item = In> + Send + 'static,
        SinkFn: FnMut(Out) -> SinkFut + Send + 'static,
        SinkFut: Future<Output = ArgusResult<()>> + Send + 'static,
    {
        let stage_count = self.stages.len();
        let mut txs = Vec::with_capacity(stage_count + 1);
        let mut rxs = Vec::with_capacity(stage_count + 1);
        for _ in 0..=stage_count {
            let (tx, rx) = mpsc::channel::<Box<dyn std::any::Any + Send>>(self.buffer_size);
            txs.push(tx);
            rxs.push(rx);
        }

        let cancel = CancellationToken::new();
        let mut join_set: JoinSet<ArgusResult<()>> = JoinSet::new();

        // Producer task
        let first_tx = txs.remove(0);
        let cancel_prod = cancel.clone();
        join_set.spawn(async move {
            let mut s = Box::pin(source);
            loop {
                let next_item = tokio::select! {
                    biased;
                    () = cancel_prod.cancelled() => return Ok(()),
                    item = s.next() => item,
                };
                let Some(item) = next_item else {
                    break;
                };
                let boxed: Box<dyn std::any::Any + Send> = Box::new(item);
                tokio::select! {
                    biased;
                    () = cancel_prod.cancelled() => return Ok(()),
                    res = first_tx.send(boxed) => {
                        if res.is_err() {
                            return Ok(());
                        }
                    }
                }
            }
            Ok(())
        });

        // Stage worker tasks
        let mut rx_iter = rxs.into_iter();
        let mut tx_iter = txs.into_iter();
        for stage in self.stages {
            let in_rx = Arc::new(AsyncMutex::new(rx_iter.next().expect("stage in_rx")));
            let out_tx = tx_iter.next().expect("stage out_tx");
            for _ in 0..stage.concurrency {
                let rx_ref = in_rx.clone();
                let tx_ref = out_tx.clone();
                let func = stage.transform.clone();
                let cancel_st = cancel.clone();
                join_set.spawn(async move {
                    loop {
                        let item = tokio::select! {
                            biased;
                            () = cancel_st.cancelled() => return Ok(()),
                            msg = async {
                                let mut g = rx_ref.lock().await;
                                g.recv().await
                            } => msg,
                        };
                        let Some(payload) = item else {
                            return Ok(());
                        };
                        let output = tokio::select! {
                            biased;
                            () = cancel_st.cancelled() => return Ok(()),
                            res = func(payload) => res,
                        }?;
                        tokio::select! {
                            biased;
                            () = cancel_st.cancelled() => return Ok(()),
                            res = tx_ref.send(output) => {
                                if res.is_err() {
                                    return Ok(());
                                }
                            }
                        }
                    }
                });
            }
            // Drop original out_tx so channel closes cleanly once all stage workers exit.
            drop(out_tx);
        }

        let mut last_rx = rx_iter.next().expect("final rx");
        let results = Arc::new(AsyncMutex::new(Vec::<Out>::new()));
        let results_clone = results.clone();
        let cancel_sink = cancel.clone();
        let mut sink_opt = sink;

        join_set.spawn(async move {
            loop {
                let item = tokio::select! {
                    biased;
                    () = cancel_sink.cancelled() => return Ok(()),
                    msg = last_rx.recv() => msg,
                };
                let Some(boxed) = item else {
                    return Ok(());
                };
                let typed = *boxed
                    .downcast::<Out>()
                    .map_err(|_| ArgusError::unknown("Pipeline output downcast failed"))?;
                if let Some(sink_fn) = sink_opt.as_mut() {
                    sink_fn(typed).await?;
                } else {
                    results_clone.lock().await.push(typed);
                }
            }
        });

        let mut first_err: Option<ArgusError> = None;
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                        cancel.cancel();
                    }
                }
                Err(join_err) => {
                    if first_err.is_none() && !join_err.is_cancelled() {
                        first_err = Some(ArgusError::unknown(format!(
                            "Pipeline task panicked: {join_err}"
                        )));
                        cancel.cancel();
                    }
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }

        let out = std::mem::take(&mut *results.lock().await);
        Ok(out)
    }
}
