use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use futures_util::stream;
use http_body_util::BodyExt;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tower::ServiceExt;

use argus_forge::http_adapter::OrdersApp;
use argus_forge::testing::{FakeClock, FakeMailTransport, FakeMetrics};
use argus_forge::{
    ArgusError, AsyncJsonLogger, Attachment, BackoffStrategy, BulkheadRegistry, CheckpointStore,
    CircuitBreaker, CircuitState, Clock, CoreSettings, CursorDirection, CursorValue,
    DatabaseEngine, DatabaseSettings, DecorrelatedJitterBackoff, EmailAddress, EmailMessageData,
    EnvReader, ErrorCode, ExponentialBackoff, FixedBackoff, HealthReport, HealthStatus,
    IdempotencyExecutor, InMemoryCheckpointStore, InMemoryIdempotencyStore,
    InMemorySuppressionStore, JsonLogger, KeyRange, Lifecycle, LifecycleManager, LogLevel,
    LoggerConfig, MailSender, OperationContext, PipelineBuilder, RateLimiter, ReadWriteRouter,
    ReplicaEndpoint, RetryPolicy, SecretStr, SingleFlight, SmtpOutcome, SuppressionReason,
    SuppressionStore, TemplateRenderer, TokenBucketRateLimiter, WorkerPool, advisory_lock_id,
    batch_async, build_mime_bytes, classify_smtp_reply, decode_cursor, encode_cursor,
    for_update_clause, get_current_context, group_by_partition, hash_partition, html_to_plain_text,
    is_retryable_db_error, measure_duration, normalize_dsn, normalize_email, partition_int_range,
    run_with_timeout, use_context, windowed_batch_async,
};

#[derive(Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct MockLifecycle {
    name: String,
    fail_start: bool,
    healthy: bool,
    events: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl Lifecycle for MockLifecycle {
    fn name(&self) -> &str {
        &self.name
    }
    async fn start(&self) -> argus_forge::ArgusResult<()> {
        if self.fail_start {
            return Err(ArgusError::external_dependency(format!(
                "{} boot failed",
                self.name
            )));
        }
        self.events.lock().push(format!("start:{}", self.name));
        Ok(())
    }
    async fn stop(&self) -> argus_forge::ArgusResult<()> {
        self.events.lock().push(format!("stop:{}", self.name));
        Ok(())
    }
    async fn health_check(&self) -> HealthReport {
        HealthReport::new(
            &self.name,
            if self.healthy {
                HealthStatus::Healthy
            } else {
                HealthStatus::Unhealthy
            },
        )
    }
}

#[test]
fn core_secret_and_env_reader() {
    let sec = SecretStr::new("super-secret-password");
    assert_eq!(format!("{sec}"), "***");
    assert_eq!(format!("{sec:?}"), "SecretStr('***')");
    assert_eq!(sec.secret_value(), "super-secret-password");
    assert!(sec.is_set());

    let env = HashMap::from([
        ("ARGUS_SERVICE_NAME".to_owned(), "orders-api".to_owned()),
        ("ARGUS_LOG_LEVEL".to_owned(), "debug".to_owned()),
        (
            "ARGUS_DEFAULT_TIMEOUT_SECONDS".to_owned(),
            "12.5".to_owned(),
        ),
        ("ARGUS_FLAG".to_owned(), "yes".to_owned()),
        ("ARGUS_COUNT".to_owned(), "42".to_owned()),
    ]);
    let settings = CoreSettings::from_env(Some(env.clone()), None).unwrap();
    assert_eq!(settings.service_name, "orders-api");
    assert_eq!(settings.log_level, "DEBUG");
    assert!((settings.default_timeout_seconds - 12.5).abs() < 1e-9);

    let reader = EnvReader::new(Some(env), None);
    assert!(reader.get_bool("FLAG", false).unwrap());
    assert_eq!(reader.get_int("COUNT", 1, Some(10)).unwrap(), 42);
    assert!(reader.get_int("COUNT", 1, Some(100)).is_err());
    assert!(reader.require_str("MISSING").is_err());
}

#[tokio::test]
async fn core_context_lifecycle_and_logging() {
    let clock = Arc::new(FakeClock::new(100.0, None, false));
    let parent =
        OperationContext::create(Some("corr-123".to_owned()), Some(10.0), &*clock).unwrap();
    let child = parent.with_timeout(20.0, &*clock).unwrap();
    assert_eq!(child.remaining_seconds(&*clock), Some(10.0)); // never extends parent
    let tighter = parent.with_timeout(3.0, &*clock).unwrap();
    assert_eq!(tighter.remaining_seconds(&*clock), Some(3.0));

    use_context(parent.clone(), async {
        assert_eq!(get_current_context().unwrap().correlation_id, "corr-123");
        let buf = SharedBuffer::default();
        let raw_buf = buf.0.clone();
        let logger = JsonLogger::with_writer(
            LoggerConfig {
                level: LogLevel::Info,
                logger_name: "test".to_owned(),
                service_name: "svc".to_owned(),
                environment: "test".to_owned(),
                clock: clock.clone(),
            },
            Box::new(buf),
        );
        let err = ArgusError::conflict("row locked");
        logger.error("boom", None, Some(&err));
        let line = String::from_utf8(raw_buf.lock().clone()).unwrap();
        let parsed: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(parsed["correlation_id"], "corr-123");
        assert_eq!(parsed["error"]["error_code"], "CONFLICT");
        assert_eq!(parsed["error"]["retryable"], true);
    })
    .await;
    assert!(get_current_context().is_none());

    // AsyncJsonLogger flushes on stop
    let abuf = SharedBuffer::default();
    let raw_abuf = abuf.0.clone();
    let mut alog = AsyncJsonLogger::start(LoggerConfig::default(), Box::new(abuf), 64);
    alog.log(LogLevel::Info, "hello async", None, None);
    alog.stop();
    let out = String::from_utf8(raw_abuf.lock().clone()).unwrap();
    assert!(out.contains("hello async"));

    // LifecycleManager rollback + reverse stop
    let events = Arc::new(Mutex::new(Vec::new()));
    let lm = LifecycleManager::with_defaults();
    lm.register(Arc::new(MockLifecycle {
        name: "a".to_owned(),
        fail_start: false,
        healthy: true,
        events: events.clone(),
    }))
    .await
    .unwrap();
    lm.register(Arc::new(MockLifecycle {
        name: "b".to_owned(),
        fail_start: true,
        healthy: false,
        events: events.clone(),
    }))
    .await
    .unwrap();
    assert!(lm.start_all().await.is_err());
    assert_eq!(*events.lock(), vec!["start:a", "stop:a"]);

    let metrics = FakeMetrics::new();
    let _ = measure_duration(&metrics, "op_dur", None, &*clock, || async {
        clock.advance(0.25);
        1
    })
    .await;
    assert_eq!(metrics.observations.lock().len(), 1);
    assert!((metrics.observations.lock()[0].value - 0.25).abs() < 1e-9);
}

#[tokio::test]
async fn resilience_timeout_retry_and_breaker() {
    let clock = Arc::new(FakeClock::new(0.0, None, true));
    let metrics = Arc::new(FakeMetrics::new());

    // Timeout fires via virtual clock
    let clk_c = clock.clone();
    let met_c = metrics.clone();
    let h = tokio::spawn(async move {
        run_with_timeout(
            Some(2.0),
            None,
            Some(clk_c.clone()),
            Some(met_c),
            || async move {
                clk_c.sleep(5.0).await;
                Ok(42)
            },
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    clock.advance(2.5);
    let res = h.await.unwrap();
    assert_eq!(res.unwrap_err().code, ErrorCode::Timeout);
    assert_eq!(metrics.count("operation_timeout_total"), 1.0);

    // RetryPolicy does not retry PermanentError
    let fast_clock = Arc::new(FakeClock::new(0.0, None, false));
    let policy = RetryPolicy::new(
        3,
        Arc::new(FixedBackoff::new(0.1).unwrap()),
        None,
        Some(fast_clock.clone()),
        Some(metrics.clone()),
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = calls.clone();
    let err = policy
        .execute(None, || {
            let c = calls_c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(ArgusError::configuration("bad input"))
            }
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Configuration);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // RetryPolicy exhausts transient errors
    let calls2 = Arc::new(AtomicUsize::new(0));
    let err2 = policy
        .execute(None, || {
            let c = calls2.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(ArgusError::external_dependency("down"))
            }
        })
        .await
        .unwrap_err();
    assert_eq!(err2.code, ErrorCode::RetryExhausted);
    assert_eq!(calls2.load(Ordering::SeqCst), 3);

    // CircuitBreaker state check
    let cb = CircuitBreaker::new(
        "test-cb",
        1,
        5.0,
        1,
        1,
        None,
        Some(fast_clock.clone()),
        None,
    )
    .unwrap();
    let _ = cb
        .call(|| async { Err::<(), _>(ArgusError::external_dependency("err")) })
        .await;
    assert_eq!(cb.state(), CircuitState::Open);
    let open_err = cb.call(|| async { Ok(()) }).await.unwrap_err();
    assert_eq!(open_err.code, ErrorCode::CircuitOpen);
    fast_clock.advance(5.0);
    assert_eq!(cb.state(), CircuitState::HalfOpen);
    cb.call(|| async { Ok(()) }).await.unwrap();
    assert_eq!(cb.state(), CircuitState::Closed);

    // Backoff validation
    assert!(FixedBackoff::new(-1.0).is_err());
    assert!(ExponentialBackoff::new(1.0, 0.5, 2.0, false, None).is_err());
    assert!(DecorrelatedJitterBackoff::new(0.0, 1.0, None).is_err());
    assert!(FixedBackoff::new(0.1).unwrap().next_delay(0, None).is_err());
}

#[tokio::test]
async fn concurrency_primitives() {
    // BulkheadRegistry & ConcurrencyLimiter
    let reg = BulkheadRegistry::new(None, None);
    let lim = reg.get_or_create("db", 1, Some(0.0)).unwrap();
    assert!(reg.get_or_create("db", 2, Some(0.0)).is_err());
    let permit = lim.acquire(None).await.unwrap();
    let shed = lim.acquire(None).await;
    assert_eq!(shed.err().unwrap().code, ErrorCode::Backpressure);
    drop(permit);
    assert_eq!(reg.snapshot()["db"].available, 1);

    // RateLimiter
    let clk = Arc::new(FakeClock::new(0.0, None, false));
    let rl =
        TokenBucketRateLimiter::new(10.0, 2.0, "rl", Some(2), Some(clk.clone()), None).unwrap();
    assert!(rl.acquire("k1", 2.0, false, None).await.unwrap().allowed);
    let rerr = rl.acquire("k1", 1.0, false, None).await.unwrap_err();
    assert_eq!(rerr.code, ErrorCode::RateLimit);
    // Blocking wait refills
    assert!(rl.acquire("k1", 1.0, true, None).await.unwrap().allowed);

    // SingleFlight coalescing
    let sf = Arc::new(SingleFlight::<i32>::new("sf", None));
    let execs = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..5 {
        let sf_c = sf.clone();
        let ex_c = execs.clone();
        handles.push(tokio::spawn(async move {
            sf_c.call_detailed("same-key", move || async move {
                ex_c.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                Ok(99)
            })
            .await
            .unwrap()
        }));
    }
    let mut any_shared = false;
    for h in handles {
        let r = h.await.unwrap();
        assert_eq!(r.value, 99);
        if r.shared {
            any_shared = true;
        }
    }
    assert_eq!(execs.load(Ordering::SeqCst), 1);
    assert!(any_shared);

    // WorkerPool
    let pool = WorkerPool::new(2, 10, "wp", Some(1.0), Some(5.0), None, None).unwrap();
    pool.start_pool().await.unwrap();
    let res = pool.submit(None, || async { Ok(123usize) }).await.unwrap();
    assert_eq!(res, 123);
    pool.stop_pool().await.unwrap();

    // IdempotencyExecutor
    let store = Arc::new(InMemoryIdempotencyStore::new(Some(100), Some(clk)).unwrap());
    let exec = IdempotencyExecutor::new(store, Some(60.0), None).unwrap();
    let run_cnt = Arc::new(AtomicUsize::new(0));
    let rc1 = run_cnt.clone();
    let v1 = exec
        .execute("k-1", &json!({"a": 1, "b": 2}), || async move {
            rc1.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"ok": true}))
        })
        .await
        .unwrap();
    let rc2 = run_cnt.clone();
    let v2 = exec
        .execute("k-1", &json!({"b": 2, "a": 1}), || async move {
            rc2.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"ok": false}))
        })
        .await
        .unwrap();
    assert_eq!(v1, v2);
    assert_eq!(run_cnt.load(Ordering::SeqCst), 1);
    let cerr = exec
        .execute("k-1", &json!({"a": 999}), || async { Ok(json!({})) })
        .await
        .unwrap_err();
    assert_eq!(cerr.code, ErrorCode::IdempotencyConflict);
}

#[test]
fn db_settings_cursors_locking_and_router() {
    assert_eq!(
        normalize_dsn("postgresql+asyncpg://u:p@host:5432/db"),
        "postgresql://u:p@host:5432/db"
    );
    let mut cfg = DatabaseSettings::new(SecretStr::new(
        "postgresql://argus:argus@localhost:6432/argus_forge",
    ));
    cfg.pgbouncer_transaction_mode = true;
    cfg.validate().unwrap();
    assert!(cfg.effective_use_null_pool());
    assert!(cfg.disable_prepared_statements());

    let id1 = advisory_lock_id("argus:migrations").unwrap();
    let id2 = advisory_lock_id("argus:migrations").unwrap();
    assert_eq!(id1, id2);
    assert_eq!(
        for_update_clause(true, false).unwrap(),
        "FOR UPDATE SKIP LOCKED"
    );
    assert!(for_update_clause(true, true).is_err());

    // Bool version in cursor must be rejected
    let bad_bool = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        br#"{"v":true,"values":[1],"direction":"asc"}"#,
    );
    assert_eq!(
        decode_cursor(&bad_bool).unwrap_err().code,
        ErrorCode::Configuration
    );

    let encoded = encode_cursor(&[CursorValue::Int(42)], CursorDirection::Desc, None).unwrap();
    let decoded = decode_cursor(&encoded).unwrap();
    assert_eq!(decoded.values, vec![CursorValue::Int(42)]);

    // ReadWriteRouter
    let clock = Arc::new(FakeClock::new(10.0, None, false));
    let metrics = Arc::new(FakeMetrics::new());
    let primary = Arc::new(
        DatabaseEngine::new(
            DatabaseSettings::new(SecretStr::new(
                "postgresql://argus:argus@localhost:5432/argus_forge",
            )),
            "primary",
            None,
            Some(clock.clone()),
            None,
        )
        .unwrap(),
    );
    let rep_eng = Arc::new(
        DatabaseEngine::new(
            DatabaseSettings::new(SecretStr::new(
                "postgresql://argus:argus@localhost:5432/argus_forge",
            )),
            "replica-1",
            None,
            Some(clock.clone()),
            None,
        )
        .unwrap(),
    );
    let router = ReadWriteRouter::new(
        primary,
        vec![ReplicaEndpoint::new("replica-1", rep_eng, 1).unwrap()],
        2.0,
        5.0,
        100,
        Some(clock.clone()),
        Some(metrics.clone()),
    )
    .unwrap();

    assert_eq!(router.select_read_engine(None).0, "replica-1");
    router.mark_write("user-7");
    assert_eq!(router.select_read_engine(Some("user-7")).0, "primary");
    clock.advance(6.0);
    assert_eq!(router.select_read_engine(Some("user-7")).0, "replica-1");

    // SQLSTATE retry check
    let e = ArgusError::external_dependency("deadlock").with_detail("sqlstate", json!("40P01"));
    assert!(is_retryable_db_error(&e));
}

#[tokio::test]
async fn data_batching_checkpoint_partitioning_and_pipeline() {
    // batch_async
    let s = stream::iter(0..5);
    let batches: Vec<Vec<i32>> = futures_util::StreamExt::collect(batch_async(s, 2).unwrap()).await;
    assert_eq!(batches, vec![vec![0, 1], vec![2, 3], vec![4]]);

    // windowed_batch_async
    let clk = Arc::new(FakeClock::new(0.0, None, false));
    let ws = stream::iter(0..3);
    let wbatches: Vec<Vec<i32>> =
        futures_util::StreamExt::collect(windowed_batch_async(ws, 2, 1.0, clk.clone()).unwrap())
            .await;
    assert_eq!(wbatches, vec![vec![0, 1], vec![2]]);

    // CheckpointStore
    let cp_store = InMemoryCheckpointStore::new(Some(clk));
    cp_store.save("job1", json!({"offset": 50})).await.unwrap();
    assert_eq!(
        cp_store.load("job1").await.unwrap().unwrap().cursor,
        json!({"offset": 50})
    );
    cp_store.clear("job1").await.unwrap();
    assert!(cp_store.load("job1").await.unwrap().is_none());

    // Partitioning
    let ranges = partition_int_range(0, 10, 3).unwrap();
    assert_eq!(
        ranges,
        vec![
            KeyRange { start: 0, end: 4 },
            KeyRange { start: 4, end: 7 },
            KeyRange { start: 7, end: 10 },
        ]
    );
    let p1 = hash_partition("tenant-42", 8).unwrap();
    let p2 = hash_partition("tenant-42", 8).unwrap();
    assert_eq!(p1, p2);
    let grouped = group_by_partition(["a", "b", "c"], |s| *s, 4).unwrap();
    assert_eq!(grouped.values().map(Vec::len).sum::<usize>(), 3);

    // PipelineBuilder
    let pipeline = PipelineBuilder::<i32>::new(8)
        .unwrap()
        .map_stage(2, |x| async move { Ok(x * 2) })
        .unwrap()
        .map_stage(2, |x| async move { Ok(x + 1) })
        .unwrap();
    let mut out = pipeline
        .run::<_, fn(i32) -> std::future::Ready<argus_forge::ArgusResult<()>>, _>(
            stream::iter(1..=5),
            None,
        )
        .await
        .unwrap();
    out.sort_unstable();
    assert_eq!(out, vec![3, 5, 7, 9, 11]);
}

#[tokio::test]
async fn mail_mime_templates_suppression_and_sender() {
    // Header injection defense
    assert!(EmailAddress::new("bad\r\n@example.com", None).is_err());
    assert!(EmailAddress::new("no-at-sign", None).is_err());
    let sender = EmailAddress::new("noreply@argus-forge.local", Some("Argus".to_owned())).unwrap();
    let to = EmailAddress::new("user@example.com", None).unwrap();
    let bcc = EmailAddress::new("secret@example.com", None).unwrap();

    let mut bad_headers = BTreeMap::new();
    bad_headers.insert("From".to_owned(), "spoof@evil.com".to_owned());
    assert!(
        EmailMessageData::new(
            sender.clone(),
            vec![to.clone()],
            "Hello",
            Some("Body".to_owned()),
            None,
            vec![],
            vec![],
            None,
            bad_headers,
            vec![],
        )
        .is_err()
    );

    let msg = EmailMessageData::new(
        sender.clone(),
        vec![to.clone()],
        "Welcome",
        Some("Plain".to_owned()),
        Some("<p>HTML</p>".to_owned()),
        vec![],
        vec![bcc],
        None,
        BTreeMap::new(),
        vec![Attachment::new("note.txt", b"hi".to_vec(), Some("text/plain"), false, None).unwrap()],
    )
    .unwrap();
    let raw = String::from_utf8_lossy(&build_mime_bytes(&msg).unwrap()).into_owned();
    assert!(!raw.contains("secret@example.com")); // Bcc must stay out of MIME headers
    assert_eq!(
        msg.all_recipients(),
        vec!["user@example.com", "secret@example.com"]
    );

    // Templates autoescape + fallback
    let tpl = TemplateRenderer::new(
        None,
        Some(HashMap::from([
            ("welcome.subject.j2".to_owned(), "Hi {{ name }}".to_owned()),
            (
                "welcome.html.j2".to_owned(),
                "<p>Hello {{ name }}</p>".to_owned(),
            ),
        ])),
    )
    .unwrap();
    let rendered = tpl
        .render("welcome", &json!({"name": "<script>xss</script>"}))
        .unwrap();
    assert!(rendered.html_body.unwrap().contains("&lt;script&gt;"));
    assert_eq!(html_to_plain_text("<p>A</p><p>B</p>"), "A\nB");
    assert!(tpl.render("welcome", &json!({})).is_err());

    // MailSender + suppression + auto hard bounce
    assert_eq!(
        normalize_email("  User@Example.COM ").unwrap(),
        "user@example.com"
    );
    let transport = Arc::new(FakeMailTransport::new());
    let suppression = Arc::new(InMemorySuppressionStore::new(None));
    suppression
        .suppress("blocked@example.com", SuppressionReason::Manual, None)
        .await
        .unwrap();
    let mail_sender = MailSender::new(
        transport.clone(),
        Some(suppression.clone()),
        None,
        None,
        None,
        None,
        None,
        None,
    )
    .unwrap();

    // All suppressed -> skipped cleanly
    let blocked_msg = EmailMessageData::new(
        sender.clone(),
        vec![EmailAddress::new("blocked@example.com", None).unwrap()],
        "Hi",
        Some("Test".to_owned()),
        None,
        vec![],
        vec![],
        None,
        BTreeMap::new(),
        vec![],
    )
    .unwrap();
    let skipped = mail_sender.send(&blocked_msg, None).await.unwrap();
    assert!(!skipped.sent);
    assert_eq!(skipped.suppressed_recipients, vec!["blocked@example.com"]);

    // Hard bounce auto-suppresses
    let cls = classify_smtp_reply(550, "550 5.1.1 user unknown", Some("5.1.1"));
    assert_eq!(cls.outcome, SmtpOutcome::Suppress);
    transport.fail_next(
        ArgusError::external_dependency("550 5.1.1 user unknown")
            .with_retryable(false)
            .with_detail("outcome", json!("SUPPRESS"))
            .with_detail("suppress_recipients", json!(["bounce@example.com"])),
    );
    let bounce_msg = EmailMessageData::new(
        sender,
        vec![EmailAddress::new("bounce@example.com", None).unwrap()],
        "Hi",
        Some("Test".to_owned()),
        None,
        vec![],
        vec![],
        None,
        BTreeMap::new(),
        vec![],
    )
    .unwrap();
    assert!(mail_sender.send(&bounce_msg, None).await.is_err());
    assert!(
        suppression
            .is_suppressed("bounce@example.com")
            .await
            .unwrap()
    );

    // HTTP adapter validation check (missing header / invalid route without live DB needed)
    let db = Arc::new(
        DatabaseEngine::new(
            DatabaseSettings::new(SecretStr::new(
                "postgresql://argus:argus@localhost:5432/argus_forge",
            )),
            "postgres",
            None,
            None,
            None,
        )
        .unwrap(),
    );
    let app = OrdersApp::new(db).await.unwrap().router();
    let missing_hdr = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/orders")
                .body(Body::from(r#"{"sku":"pro"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_hdr.status(), StatusCode::BAD_REQUEST);

    let not_found = app
        .clone()
        .oneshot(Request::builder().uri("/nope").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        not_found
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let body_bytes = not_found.into_body().collect().await.unwrap().to_bytes();
    let nf_json: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(nf_json["error"], "Not found");

    // 1 MiB body limit returns 413 Payload Too Large
    let oversized = vec![b'a'; 1024 * 1024 + 16];
    let too_large = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/orders")
                .header("idempotency-key", "oversized-1")
                .body(Body::from(oversized))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let _ = Utc::now();
}

#[tokio::test]
async fn pipeline_aborts_blocked_producer_immediately_on_stage_error() {
    // Producer emits items forever; stage 2 fails on the very first item while upstream
    // is blocked on buffer_size=1. Must return Err immediately rather than deadlocking.
    let endless = stream::unfold(0_i32, |n| async move {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        Some((n, n + 1))
    });
    let pipeline = PipelineBuilder::<i32>::new(1)
        .unwrap()
        .map_stage(1, |x| async move { Ok(x + 1) })
        .unwrap()
        .map_stage(1, |_x| async move {
            Err::<i32, _>(ArgusError::external_dependency("stage 2 exploded"))
        })
        .unwrap();

    let res = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        pipeline.run::<_, fn(i32) -> std::future::Ready<argus_forge::ArgusResult<()>>, _>(
            endless, None,
        ),
    )
    .await
    .expect("pipeline must abort without deadlocking");
    assert_eq!(res.unwrap_err().code, ErrorCode::ExternalDependency);
}

#[tokio::test]
async fn db_and_smtp_tls_cert_validation_errors_surface_loudly() {
    let mut db_cfg = DatabaseSettings::new(SecretStr::new(
        "postgresql://argus:argus@localhost:5432/argus_forge",
    ));
    db_cfg.ssl_root_cert = Some("nonexistent-ca-cert-file.pem".to_owned());
    let db_eng = DatabaseEngine::new(db_cfg, "tls-test", None, None, None).unwrap();
    let db_err = db_eng.start_engine().await.unwrap_err();
    assert_eq!(db_err.code, ErrorCode::Configuration);

    let mut smtp_cfg = argus_forge::SmtpSettings::new("localhost", 587);
    smtp_cfg.ca_file = Some("nonexistent-smtp-ca.pem".to_owned());
    let smtp = argus_forge::SmtpTransport::new(smtp_cfg, "tls-smtp", None, None).unwrap();
    let smtp_err = smtp.start_transport().await.unwrap_err();
    assert_eq!(smtp_err.code, ErrorCode::Configuration);
}

#[tokio::test]
async fn rate_limiter_bounded_keys_and_ttl_validation() {
    use argus_forge::{
        IdempotencyStore, InMemoryIdempotencyStore, RateLimiter, TokenBucketRateLimiter,
    };

    // Repeated access on a hot bounded key set must not grow unbounded or fail eviction.
    let clk = Arc::new(FakeClock::new(0.0, None, false));
    let rl = TokenBucketRateLimiter::new(
        1000.0,
        10.0,
        "hot-lru",
        Some(2),
        Some(clk.clone()),
        None,
    )
    .unwrap();
    for _ in 0..1500 {
        clk.advance(0.01);
        let d1 = rl.allow("hot-a", 0.01).await.unwrap();
        let d2 = rl.allow("hot-b", 0.01).await.unwrap();
        assert!(d1.allowed && d2.allowed);
    }
    let d3 = rl.allow("cold-c", 1.0).await.unwrap();
    assert!(d3.allowed);

    // Zero or negative TTL must fail loudly instead of silently coercing.
    let mem_store = Arc::new(InMemoryIdempotencyStore::new(None, Some(clk)).unwrap());
    let exec = IdempotencyExecutor::new(mem_store.clone(), Some(0.0), None);
    assert!(exec.is_err());
    let err = mem_store.try_acquire("k", "h", 0.0).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Configuration);
}

#[test]
fn read_write_router_az_locality() {
    let mk_eng = |name: &str| {
        Arc::new(
            DatabaseEngine::new(
                DatabaseSettings::new(SecretStr::new(
                    "postgresql://argus:argus@localhost:5432/argus_forge",
                )),
                name,
                None,
                None,
                None,
            )
            .unwrap(),
        )
    };
    let primary = mk_eng("primary");
    let rep_a = ReplicaEndpoint::new("rep-a", mk_eng("rep-a"), 1)
        .unwrap()
        .with_availability_zone("ap-south-1a");
    let rep_b = ReplicaEndpoint::new("rep-b", mk_eng("rep-b"), 3)
        .unwrap()
        .with_availability_zone("ap-south-1b");

    let router = ReadWriteRouter::new(
        primary.clone(),
        vec![rep_a, rep_b],
        2.0,
        5.0,
        100,
        None,
        None,
    )
    .unwrap()
    .with_local_availability_zone("ap-south-1a");

    for _ in 0..5 {
        assert_eq!(router.select_read_engine(None).0, "rep-a");
    }

    // Remote failover when local replica is unhealthy
    let mut rep_a_down = ReplicaEndpoint::new("rep-a", mk_eng("rep-a"), 1)
        .unwrap()
        .with_availability_zone("ap-south-1a");
    rep_a_down.healthy = false;
    let rep_b_ok = ReplicaEndpoint::new("rep-b", mk_eng("rep-b"), 1)
        .unwrap()
        .with_availability_zone("ap-south-1b");
    let router_remote = ReadWriteRouter::new(
        primary.clone(),
        vec![rep_a_down, rep_b_ok],
        2.0,
        5.0,
        100,
        None,
        None,
    )
    .unwrap()
    .with_local_availability_zone("ap-south-1a");
    assert_eq!(router_remote.select_read_engine(None).0, "rep-b");

    // Primary fallback when all replicas are unhealthy
    let mut rep_a_bad = ReplicaEndpoint::new("rep-a", mk_eng("rep-a"), 1)
        .unwrap()
        .with_availability_zone("ap-south-1a");
    rep_a_bad.healthy = false;
    let mut rep_b_bad = ReplicaEndpoint::new("rep-b", mk_eng("rep-b"), 1)
        .unwrap()
        .with_availability_zone("ap-south-1b");
    rep_b_bad.healthy = false;
    let router_fb = ReadWriteRouter::new(
        primary,
        vec![rep_a_bad, rep_b_bad],
        2.0,
        5.0,
        100,
        None,
        None,
    )
    .unwrap()
    .with_local_availability_zone("ap-south-1a");
    assert_eq!(router_fb.select_read_engine(None).0, "primary");
}

#[tokio::test]
async fn outbox_relay_backoff_and_cleanup_sent_validation() {
    use argus_forge::OutboxRelay;
    use argus_forge::db::outbox::OutboxRelayConfig;

    let eng = Arc::new(
        DatabaseEngine::new(
            DatabaseSettings::new(SecretStr::new(
                "postgresql://argus:argus@localhost:5432/argus_forge",
            )),
            "pg",
            None,
            None,
            None,
        )
        .unwrap(),
    );

    let bad = OutboxRelay::new(
        eng.clone(),
        OutboxRelayConfig {
            poll_interval_seconds: 1.0,
            max_poll_interval_seconds: Some(0.5),
            ..Default::default()
        },
    );
    assert!(bad.is_err());

    let relay = OutboxRelay::new(
        eng,
        OutboxRelayConfig {
            poll_interval_seconds: 0.1,
            max_poll_interval_seconds: Some(2.0),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        relay.cleanup_sent(-1.0, 100).await.unwrap_err().code,
        ErrorCode::Configuration
    );
    assert_eq!(
        relay.cleanup_sent(60.0, 0).await.unwrap_err().code,
        ErrorCode::Configuration
    );
}

#[tokio::test]
async fn mail_attachment_storage_uri_offload() {
    use argus_forge::{AttachmentResolver, MailDeliveryQueue, OutboxEvent, OutboxWriter};

    struct MockResolver;
    #[async_trait::async_trait]
    impl AttachmentResolver for MockResolver {
        async fn resolve(&self, uri: &str) -> argus_forge::ArgusResult<Vec<u8>> {
            assert_eq!(uri, "s3://argus-bucket/doc.pdf");
            Ok(b"%PDF-rust".to_vec())
        }
    }

    let transport = Arc::new(FakeMailTransport::new());
    let sender = Arc::new(
        MailSender::new(transport.clone(), None, None, None, None, None, None, None).unwrap(),
    );
    let writer = Arc::new(OutboxWriter::new(None));
    let queue = MailDeliveryQueue::new(writer, sender, None)
        .with_attachment_resolver(Arc::new(MockResolver));

    let att = Attachment::from_storage_uri(
        "doc.pdf",
        "s3://argus-bucket/doc.pdf",
        Some("application/pdf"),
        false,
        None,
    )
    .unwrap();
    assert_eq!(att.storage_uri.as_deref(), Some("s3://argus-bucket/doc.pdf"));

    let event = OutboxEvent {
        id: 1,
        topic: "mail.send".to_owned(),
        payload: json!({
            "sender": {"address": "noreply@argus.local", "display_name": null},
            "to": [{"address": "user@example.com", "display_name": null}],
            "cc": [],
            "bcc": [],
            "reply_to": null,
            "subject": "Doc",
            "text_body": "Attached",
            "html_body": null,
            "headers": {},
            "attachments": [{
                "filename": "doc.pdf",
                "content_type": "application/pdf",
                "inline": false,
                "content_id": null,
                "storage_uri": "s3://argus-bucket/doc.pdf"
            }]
        }),
        correlation_id: None,
        attempts: 0,
        max_attempts: 3,
        claim_version: 1,
    };

    let res = queue.handle_outbox_event(&event).await.unwrap();
    assert!(res.sent);
    assert_eq!(
        transport.sent_messages.lock()[0].attachments[0].content,
        b"%PDF-rust"
    );
}

#[test]
fn rust_streaming_cursor_sql_builder() {
    let (decl, fetch, close) =
        argus_forge::data::streaming::build_cursor_sql("argus_cur_1234", "SELECT id FROM items", 250);
    assert_eq!(
        decl,
        "DECLARE argus_cur_1234 NO SCROLL CURSOR FOR SELECT id FROM items"
    );
    assert_eq!(fetch, "FETCH 250 FROM argus_cur_1234");
    assert_eq!(close, "CLOSE argus_cur_1234");
}
