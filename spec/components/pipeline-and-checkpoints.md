# Data Pipelines, Batching, Streaming & Checkpoints Specification

## Bounded Pipeline (`PipelineBuilder`)
- `buffer_size >= 1` (bounded channels/queues between producer, transform stages, and sink/collector).
- Each stage specifies `concurrency >= 1`.
- **Backpressure:** Slow sinks automatically throttle upstream stages and the producer via bounded queue capacity.
- **Abort-safe failure propagation:** If ANY stage, producer, or sink raises an error or is canceled:
  - Immediately cancel sibling tasks and close/shut down queues (never block awaiting sentinel `put(_END)` on a full downstream queue).
  - Surface the first error promptly rather than waiting on blocked upstream `JoinHandle`s sequentially.

## Batching & Streaming
- `batch_async(source, max_size >= 1)` (named `batch_size` in Go/Rust): yields fixed-size chunks (plus trailing partial chunk).
- `windowed_batch_async(source, max_size >= 1, max_wait_seconds > 0)`: flushes whichever triggers first—`max_size` items or `max_wait_seconds` idle/window timeout via injectable `Clock`.
- `stream_batches`: reads large Postgres result sets using server-side cursors (`DECLARE ... CURSOR FOR ...` / `FETCH <batch_size>`, or SQLAlchemy `yield_per` server-side streaming) to bound memory.

## Checkpoints (`CheckpointStore`)
Canonical DDL: [`spec/schema/003_data_checkpoints.sql`](../schema/003_data_checkpoints.sql).
- `save(job_name, cursor)` upserts `argus_data_checkpoints (job_name, cursor_json, updated_at)` using `ON CONFLICT (job_name) DO UPDATE`.
- `load(job_name)` returns the stored cursor and timestamp, or `None`.
- `clear(job_name)` deletes the checkpoint row cleanly.

## Deterministic Partitioning
- `partition_int_range(start, end, num_partitions)` splits `[start, end)` into balanced contiguous `KeyRange`s without gaps or overlaps.
- `hash_partition(key, num_partitions)` maps `key` deterministically via `BLAKE2b` / `SHA-256` modulo `num_partitions` (consistent across processes; never language-salted built-in `hash()`).
