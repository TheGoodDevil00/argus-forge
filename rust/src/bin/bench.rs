use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::future::join_all;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;
use tokio_postgres::types::{ToSql, Type};

use argus_forge::db::outbox::OutboxRelayConfig;
use argus_forge::{
    ArgusError, ConcurrencyLimiter, CursorDirection, CursorValue, DatabaseEngine, DatabaseSettings,
    DbSession, EmailAddress, EmailMessageData, Lifecycle, MailDeliveryQueue, MailSender,
    MailTransport, OperationContext, OrderSpec, OutboxRelay, OutboxWriter, RateLimiter, SecretStr,
    SessionOptions, SmtpSettings, SmtpTransport, TokenBucketRateLimiter, WorkerPool,
    bulk_insert_chunks, copy_records_postgres, default_clock, encode_cursor,
    ensure_canonical_schema, execute_idempotent_tx, http_status_for_error, paginate_keyset,
    paginate_offset, use_context,
};

#[derive(Debug, Clone)]
struct CliArgs {
    mode: String,
    dsn: String,
    pgbouncer: bool,
    null_pool: bool,
    smtp_host: String,
    smtp_port: u16,
    host: String,
    port: u16,
    concurrency: usize,
    requests: usize,
    duration: f64,
    email_ratio: f64,
    key_prefix: String,
    reuse_keys: usize,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            mode: "worker_pool".to_owned(),
            dsn: std::env::var("ARGUS_DB_DSN").unwrap_or_else(|_| {
                "postgresql://argus:argus@localhost:5432/argus_forge".to_owned()
            }),
            pgbouncer: std::env::var("ARGUS_PGBOUNCER").as_deref() == Ok("1"),
            null_pool: false,
            smtp_host: std::env::var("ARGUS_SMTP_HOST").unwrap_or_else(|_| "localhost".to_owned()),
            smtp_port: std::env::var("ARGUS_SMTP_PORT")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(1025),
            host: "127.0.0.1".to_owned(),
            port: 9002,
            concurrency: 32,
            requests: 1200,
            duration: 0.0,
            email_ratio: 0.2,
            key_prefix: "rs-order".to_owned(),
            reuse_keys: 0,
        }
    }
}

fn parse_args() -> CliArgs {
    let mut cfg = CliArgs::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let key = args[i].as_str();
        let next_val = |idx: &mut usize| -> String {
            *idx += 1;
            args.get(*idx).cloned().unwrap_or_default()
        };
        match key {
            "--mode" => cfg.mode = next_val(&mut i),
            "--dsn" => cfg.dsn = next_val(&mut i),
            "--pgbouncer" => cfg.pgbouncer = true,
            "--pgbouncer=false" => cfg.pgbouncer = false,
            "--null-pool" => cfg.null_pool = true,
            "--smtp-host" => cfg.smtp_host = next_val(&mut i),
            "--smtp-port" => cfg.smtp_port = next_val(&mut i).parse().unwrap_or(1025),
            "--host" => cfg.host = next_val(&mut i),
            "--port" => cfg.port = next_val(&mut i).parse().unwrap_or(9002),
            "--concurrency" => cfg.concurrency = next_val(&mut i).parse().unwrap_or(32),
            "--requests" => cfg.requests = next_val(&mut i).parse().unwrap_or(1200),
            "--duration" => cfg.duration = next_val(&mut i).parse().unwrap_or(0.0),
            "--email-ratio" => cfg.email_ratio = next_val(&mut i).parse().unwrap_or(0.2),
            "--key-prefix" => cfg.key_prefix = next_val(&mut i),
            "--reuse-keys" => cfg.reuse_keys = next_val(&mut i).parse().unwrap_or(0),
            _ => {}
        }
        i += 1;
    }
    cfg
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64) * p) as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn new_bench_db(
    dsn: &str,
    pgbouncer: bool,
    null_pool: bool,
    pool_size: usize,
    max_overflow: usize,
) -> Arc<DatabaseEngine> {
    let mut settings = DatabaseSettings::new(SecretStr::new(dsn.to_owned()));
    settings.pgbouncer_transaction_mode = pgbouncer;
    settings.use_null_pool = Some(null_pool);
    settings.pool_size = pool_size;
    settings.max_overflow = max_overflow;
    if let Ok(raw) = std::env::var("ARGUS_DB_STATEMENT_TIMEOUT_MS")
        && let Ok(v) = raw.trim().parse::<u64>()
    {
        settings.statement_timeout_ms = v;
    }
    if let Ok(raw) = std::env::var("ARGUS_DB_LOCK_TIMEOUT_MS")
        && let Ok(v) = raw.trim().parse::<u64>()
    {
        settings.lock_timeout_ms = v;
    }
    if env_bool("ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS", false) {
        settings.pgbouncer_prepared_statements = true;
    }
    let engine =
        Arc::new(DatabaseEngine::new(settings, "bench-pg", None, None, None).expect("db config"));
    engine.start_engine().await.expect("start_engine");
    if !null_pool && pool_size > 0 {
        let warm = join_all((0..pool_size).map(|_| engine.acquire())).await;
        drop(warm);
    }
    engine
}

async fn run_worker_pool_bench() {
    const TOTAL_JOBS: usize = 2000;
    const IO_DELAY: Duration = Duration::from_millis(1);
    for workers in [1usize, 4, 16, 64] {
        let pool = Arc::new(
            WorkerPool::new(
                workers,
                TOTAL_JOBS,
                "bench-wp",
                Some(5.0),
                Some(30.0),
                None,
                None,
            )
            .expect("worker_pool config"),
        );
        pool.start().await.expect("pool start");
        let start = Instant::now();
        let futs = (0..TOTAL_JOBS).map(|_| {
            let p = pool.clone();
            async move {
                p.submit(None, || async move {
                    tokio::time::sleep(IO_DELAY).await;
                    Ok(())
                })
                .await
                .expect("job submit");
            }
        });
        join_all(futs).await;
        pool.stop().await.expect("pool stop");
        let elapsed = start.elapsed().as_secs_f64();
        let rate = (TOTAL_JOBS as f64) / elapsed;
        println!(
            "workers={workers:>3} jobs={TOTAL_JOBS} elapsed={elapsed:.3}s throughput={rate:.0} jobs/s"
        );
    }
}

async fn run_bulk_bench(dsn: &str, pgbouncer: bool) {
    let engine = new_bench_db(dsn, pgbouncer, false, 10, 10).await;
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS bench_bulk_rows (id INTEGER PRIMARY KEY, payload VARCHAR(64) NOT NULL)",
        )
        .await
        .expect("create table");
        tx.commit().await.expect("commit");
    }

    const TOTAL: usize = 5000;
    let payloads_5000: Vec<(i32, String)> =
        (0..TOTAL).map(|i| (i as i32, format!("row-{i}"))).collect();

    // 1. Row-by-row (500 rows)
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute("TRUNCATE TABLE bench_bulk_rows")
            .await
            .expect("truncate");
        tx.commit().await.expect("commit");
    }
    let t0 = Instant::now();
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        for (id, payload) in payloads_5000.iter().take(500) {
            tx.execute_typed(
                "INSERT INTO bench_bulk_rows (id, payload) VALUES ($1, $2)",
                &[(id, Type::INT4), (payload, Type::VARCHAR)],
            )
            .await
            .expect("insert row");
        }
        tx.commit().await.expect("commit");
    }
    println!("row_by_row (500):   {:.3}s", t0.elapsed().as_secs_f64());

    // 2. Chunked insert (5000 rows)
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute("TRUNCATE TABLE bench_bulk_rows")
            .await
            .expect("truncate");
        tx.commit().await.expect("commit");
    }
    let rows_ref: Vec<Vec<&(dyn ToSql + Sync)>> = payloads_5000
        .iter()
        .map(|(id, p)| vec![id as &(dyn ToSql + Sync), p as &(dyn ToSql + Sync)])
        .collect();
    let t1 = Instant::now();
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        bulk_insert_chunks(
            &tx,
            "bench_bulk_rows",
            &["id", "payload"],
            &[Type::INT4, Type::VARCHAR],
            &rows_ref,
            1000,
        )
        .await
        .expect("bulk_insert_chunks");
        tx.commit().await.expect("commit");
    }
    println!(
        "chunked_insert ({TOTAL}): {:.3}s",
        t1.elapsed().as_secs_f64()
    );

    // 3. Postgres binary COPY (5000 rows)
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute("TRUNCATE TABLE bench_bulk_rows")
            .await
            .expect("truncate");
        tx.commit().await.expect("commit");
    }
    let t2 = Instant::now();
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        copy_records_postgres(
            &tx,
            "bench_bulk_rows",
            &["id", "payload"],
            &[Type::INT4, Type::VARCHAR],
            &rows_ref,
            None,
        )
        .await
        .expect("copy_records_postgres");
        tx.commit().await.expect("commit");
    }
    println!(
        "postgres_copy ({TOTAL}):  {:.3}s",
        t2.elapsed().as_secs_f64()
    );

    let _ = engine.stop_engine().await;
}

async fn run_pagination_bench(dsn: &str, pgbouncer: bool) {
    let engine = new_bench_db(dsn, pgbouncer, false, 10, 10).await;
    const TOTAL: usize = 50_000;
    let items: Vec<(i32, String)> = (1..=TOTAL)
        .map(|i| (i as i32, format!("item-{i}")))
        .collect();
    let refs: Vec<Vec<&(dyn ToSql + Sync)>> = items
        .iter()
        .map(|(id, lbl)| vec![id as &(dyn ToSql + Sync), lbl as &(dyn ToSql + Sync)])
        .collect();

    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS bench_pagination_items (id INTEGER PRIMARY KEY, label VARCHAR(64) NOT NULL);
             TRUNCATE TABLE bench_pagination_items;",
        )
        .await
        .expect("setup pagination table");
        copy_records_postgres(
            &tx,
            "bench_pagination_items",
            &["id", "label"],
            &[Type::INT4, Type::VARCHAR],
            &refs,
            None,
        )
        .await
        .expect("copy 50k");
        tx.commit().await.expect("commit");
    }

    for depth in [100i64, 10_000, 45_000] {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(
                SessionOptions {
                    isolation_level: None,
                    read_only: true,
                },
                true,
            )
            .await
            .expect("begin");

        let t0 = Instant::now();
        paginate_offset(
            &tx,
            "SELECT id FROM bench_pagination_items",
            "id ASC",
            &[],
            depth,
            50,
            |r| Ok(r.get::<_, i32>(0)),
        )
        .await
        .expect("offset");
        let offset_ms = t0.elapsed().as_secs_f64() * 1000.0;

        let cur =
            encode_cursor(&[CursorValue::Int(depth)], CursorDirection::Asc, None).expect("cursor");
        let t1 = Instant::now();
        paginate_keyset(
            &tx,
            "SELECT id FROM bench_pagination_items",
            None,
            &[],
            &[OrderSpec::new("id", CursorDirection::Asc)],
            Some(&cur),
            50,
            |r| Ok(r.get::<_, i32>(0)),
            |id| vec![CursorValue::Int(i64::from(*id))],
        )
        .await
        .expect("keyset");
        let keyset_ms = t1.elapsed().as_secs_f64() * 1000.0;
        tx.commit().await.expect("commit");

        println!("depth={depth:>5}: offset={offset_ms:.2}ms  keyset={keyset_ms:.2}ms");
    }

    let _ = engine.stop_engine().await;
}

async fn run_smtp_bench(host: &str, port: u16) {
    let mut settings = SmtpSettings::new(host, port);
    settings.start_tls = false;
    settings.max_connections = 10;
    let transport =
        Arc::new(SmtpTransport::new(settings, "bench-smtp", None, None).expect("smtp cfg"));
    transport.start_transport().await.expect("smtp start");

    let msg = EmailMessageData::new(
        EmailAddress::new("bench@argus-forge.local", None).expect("from"),
        vec![EmailAddress::new("sink@example.com", None).expect("to")],
        "Benchmark",
        Some("Hello".to_owned()),
        None,
        vec![],
        vec![],
        None,
        Default::default(),
        vec![],
    )
    .expect("msg");

    const COUNT: usize = 100;
    let start = Instant::now();
    let futs = (0..COUNT).map(|_| {
        let t = transport.clone();
        let m = msg.clone();
        async move { t.send(&m, None).await.expect("send") }
    });
    join_all(futs).await;
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "pooled (10 conns, {COUNT} msgs): {elapsed:.3}s ({:.1} msg/s)",
        (COUNT as f64) / elapsed
    );

    let _ = transport.stop_transport().await;
}

#[derive(Deserialize)]
struct E2EReqMsg {
    #[serde(default)]
    action: String,
    #[serde(default)]
    id: String,
    #[serde(default)]
    sku: String,
    #[serde(default)]
    send_email: bool,
}

async fn run_e2e_server(cfg: &CliArgs) {
    let engine = new_bench_db(&cfg.dsn, cfg.pgbouncer, cfg.null_pool, 24, 12).await;
    ensure_canonical_schema(&engine)
        .await
        .expect("canonical schema");
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS hetzner_bench_orders (
                id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                sku VARCHAR(64) NOT NULL
            );
            TRUNCATE TABLE hetzner_bench_orders, argus_idempotency_keys, argus_outbox_events RESTART IDENTITY;",
        )
        .await
        .expect("prepare orders table");
        tx.commit().await.expect("commit");
    }

    let mut smtp_cfg = SmtpSettings::new(&cfg.smtp_host, cfg.smtp_port);
    smtp_cfg.start_tls = false;
    smtp_cfg.max_connections = 10;
    let transport =
        Arc::new(SmtpTransport::new(smtp_cfg, "bench-smtp", None, None).expect("smtp cfg"));
    transport.start_transport().await.expect("smtp start");

    let limiter =
        Arc::new(ConcurrencyLimiter::new(64, "db-write", Some(10.0), None, None).expect("limiter"));
    let rate_limiter = Arc::new(
        TokenBucketRateLimiter::new(10_000.0, 2_000.0, "ingress", None, None, None)
            .expect("rate_limiter"),
    );
    let writer = Arc::new(OutboxWriter::new(None));
    let sender = Arc::new(
        MailSender::new(transport.clone(), None, None, None, None, None, None, None)
            .expect("mail sender"),
    );
    let mail_queue = Arc::new(MailDeliveryQueue::new(writer, sender, None));
    let relay = Arc::new(
        OutboxRelay::new(
            engine.clone(),
            OutboxRelayConfig {
                batch_size: 50,
                poll_interval_seconds: 0.05,
                handler_concurrency: 10,
                ..Default::default()
            },
        )
        .expect("relay"),
    );
    mail_queue.register_with_relay(&relay).expect("register");
    relay.start().await.expect("relay start");

    let from_addr = EmailAddress::new("noreply@argus-forge.local", None).expect("from");
    let to_addr = EmailAddress::new("bench@example.com", None).expect("to");

    let bind_addr: SocketAddr = format!("{}:{}", cfg.host, cfg.port)
        .parse()
        .expect("valid bind addr");
    let listener = TcpListener::bind(bind_addr).await.expect("bind");
    println!("RUST_BACKEND_READY {}:{}", cfg.host, cfg.port);

    loop {
        tokio::select! {
            _ = signal::ctrl_c() => break,
            accept_res = listener.accept() => {
                let Ok((stream, _)) = accept_res else { break; };
                let _ = stream.set_nodelay(true);
                let eng = engine.clone();
                let lim = limiter.clone();
                let rl = rate_limiter.clone();
                let mq = mail_queue.clone();
                let f_addr = from_addr.clone();
                let t_addr = to_addr.clone();
                tokio::spawn(async move {
                    let (rd, wr) = stream.into_split();
                    let mut reader = BufReader::new(rd);
                    let mut writer = BufWriter::new(wr);
                    let mut line = String::with_capacity(256);
                    loop {
                        line.clear();
                        match reader.read_line(&mut line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(req) = serde_json::from_str::<E2EReqMsg>(trimmed) else {
                            continue;
                        };
                        let resp_val: Value = match req.action.as_str() {
                            "reset_stats" => json!({"ok": true}),
                            "get_stats" => {
                                if let Some(pool) = eng.pool() {
                                    let st = pool.status();
                                    json!({
                                        "total_conns": st.size,
                                        "idle_conns": st.available,
                                        "max_size": st.max_size,
                                    })
                                } else {
                                    json!({})
                                }
                            }
                            _ => {
                                let _ = rl.acquire("ingress", 1.0, true, None).await;
                                let lim_res = lim.acquire(None).await;
                                match lim_res {
                                    Err(err) => json!({"error": err.to_string()}),
                                    Ok(_permit) => {
                                        let key = req.id;
                                        let sku = req.sku;
                                        let send_email = req.send_email;
                                        let payload = json!({"sku": sku});
                                        let mq_c = mq.clone();
                                        let fa = f_addr.clone();
                                        let ta = t_addr.clone();
                                        let tx_res = execute_idempotent_tx(
                                            &eng,
                                            &key,
                                            &payload,
                                            Some(300.0),
                                            None,
                                            None,
                                            None,
                                            move |db_tx| {
                                                let s = sku.clone();
                                                let mq_inner = mq_c.clone();
                                                let fa_inner = fa.clone();
                                                let ta_inner = ta.clone();
                                                Box::pin(async move {
                                                    let row = db_tx
                                                        .query_one_typed(
                                                            "INSERT INTO hetzner_bench_orders (sku) VALUES ($1) RETURNING id",
                                                            &[(&s, Type::VARCHAR)],
                                                        )
                                                        .await?;
                                                    let order_id: i32 = row.get(0);
                                                    if send_email {
                                                        let msg = EmailMessageData::new(
                                                            fa_inner,
                                                            vec![ta_inner],
                                                            format!("Order {order_id}"),
                                                            Some(format!("Confirmed {s}")),
                                                            None,
                                                            vec![],
                                                            vec![],
                                                            None,
                                                            Default::default(),
                                                            vec![],
                                                        )?;
                                                        mq_inner.enqueue_email(db_tx, &msg, 5, None).await?;
                                                    }
                                                    Ok(json!({"order_id": order_id}))
                                                })
                                            },
                                        )
                                        .await;
                                        match tx_res {
                                            Ok(v) => v,
                                            Err(err) => json!({"error": err.to_string()}),
                                        }
                                    }
                                }
                            }
                        };
                        if let Ok(mut out_bytes) = serde_json::to_vec(&resp_val) {
                            out_bytes.push(b'\n');
                            if writer.write_all(&out_bytes).await.is_err() {
                                break;
                            }
                            if writer.flush().await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        }
    }

    let _ = relay.stop().await;
    let _ = transport.stop_transport().await;
    let _ = engine.stop_engine().await;
}

#[derive(Clone)]
struct HttpBenchState {
    engine: Arc<DatabaseEngine>,
    limiter: Arc<ConcurrencyLimiter>,
    rate_limiter: Arc<TokenBucketRateLimiter>,
    mail_queue: Arc<MailDeliveryQueue>,
    from_addr: EmailAddress,
    to_addr: EmailAddress,
}

#[derive(Deserialize)]
struct HttpOrderReq {
    sku: String,
    #[serde(default)]
    send_email: bool,
}

async fn http_op_ctx_mw(req: Request<Body>, next: Next) -> Response {
    let corr_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let ctx = match OperationContext::create(corr_id, Some(5.0), &*default_clock()) {
        Ok(c) => c,
        Err(err) => return http_err_resp(&err),
    };
    let corr_header = ctx.correlation_id.clone();
    let mut resp = use_context(ctx, next.run(req)).await;
    if let Ok(hv) = HeaderValue::from_str(&corr_header) {
        resp.headers_mut().insert("x-request-id", hv);
    }
    resp
}

fn http_err_resp(err: &ArgusError) -> Response {
    let status = StatusCode::from_u16(http_status_for_error(err))
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, axum::Json(err.to_json_value())).into_response()
}

async fn http_healthz() -> Response {
    (StatusCode::OK, axum::Json(json!({"healthy": true}))).into_response()
}

async fn http_admin_reset(State(st): State<Arc<HttpBenchState>>) -> Response {
    let res = async {
        let mut sess = DbSession::acquire(&st.engine).await?;
        let tx = sess.begin(SessionOptions::default(), true).await?;
        tx.batch_execute(
            "TRUNCATE TABLE hetzner_bench_orders, argus_idempotency_keys, argus_outbox_events RESTART IDENTITY;",
        )
        .await?;
        tx.commit().await?;
        Ok::<(), ArgusError>(())
    }
    .await;
    match res {
        Ok(()) => (StatusCode::OK, axum::Json(json!({"ok": true}))).into_response(),
        Err(err) => http_err_resp(&err),
    }
}

async fn http_create_order(
    State(st): State<Arc<HttpBenchState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let Some(idem_key) = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error": "Missing Idempotency-Key header"})),
        )
            .into_response();
    };
    let Ok(req) = serde_json::from_slice::<HttpOrderReq>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error": "Invalid JSON body"})),
        )
            .into_response();
    };
    if req.sku.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error": "Missing sku"})),
        )
            .into_response();
    }

    if let Err(err) = st.rate_limiter.acquire("ingress", 1.0, true, None).await {
        return http_err_resp(&err);
    }
    let _permit = match st.limiter.acquire(None).await {
        Ok(p) => p,
        Err(err) => return http_err_resp(&err),
    };

    let sku = req.sku;
    let send_email = req.send_email;
    let payload = json!({"sku": sku});
    let mq_c = st.mail_queue.clone();
    let fa = st.from_addr.clone();
    let ta = st.to_addr.clone();

    let tx_res = execute_idempotent_tx(
        &st.engine,
        &idem_key,
        &payload,
        Some(300.0),
        None,
        None,
        None,
        move |db_tx| {
            let s = sku.clone();
            let mq_inner = mq_c.clone();
            let fa_inner = fa.clone();
            let ta_inner = ta.clone();
            Box::pin(async move {
                let row = db_tx
                    .query_one_typed(
                        "INSERT INTO hetzner_bench_orders (sku) VALUES ($1) RETURNING id",
                        &[(&s, Type::VARCHAR)],
                    )
                    .await?;
                let order_id: i32 = row.get(0);
                if send_email {
                    let msg = EmailMessageData::new(
                        fa_inner,
                        vec![ta_inner],
                        format!("Order {order_id}"),
                        Some(format!("Confirmed {s}")),
                        None,
                        vec![],
                        vec![],
                        None,
                        Default::default(),
                        vec![],
                    )?;
                    mq_inner.enqueue_email(db_tx, &msg, 5, None).await?;
                }
                Ok(json!({"order_id": order_id, "sku": s}))
            })
        },
    )
    .await;

    match tx_res {
        Ok(v) => (StatusCode::CREATED, axum::Json(v)).into_response(),
        Err(err) => http_err_resp(&err),
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(default)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .unwrap_or(default)
}

fn env_bool(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

async fn run_http_e2e_server(cfg: &CliArgs) {
    let pool_size = env_usize("ARGUS_POOL_SIZE", 24);
    let max_overflow = env_usize("ARGUS_MAX_OVERFLOW", 12);
    let limiter_cap = env_usize("ARGUS_LIMITER_CAP", 64);
    let rate_per_sec = env_f64("ARGUS_RATE_PER_SEC", 10_000.0);
    let rate_cap = env_f64("ARGUS_RATE_CAP", 2_000.0);
    let relay_conc = env_usize("ARGUS_RELAY_CONCURRENCY", 10);
    let enable_relay = env_bool("ARGUS_ENABLE_OUTBOX_RELAY", true);

    let engine = new_bench_db(
        &cfg.dsn,
        cfg.pgbouncer,
        cfg.null_pool,
        pool_size,
        max_overflow,
    )
    .await;
    ensure_canonical_schema(&engine)
        .await
        .expect("canonical schema");
    {
        let mut sess = DbSession::acquire(&engine).await.expect("acquire");
        let tx = sess
            .begin(SessionOptions::default(), true)
            .await
            .expect("begin");
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS hetzner_bench_orders (
                id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                sku VARCHAR(64) NOT NULL
            );
            TRUNCATE TABLE hetzner_bench_orders, argus_idempotency_keys, argus_outbox_events RESTART IDENTITY;",
        )
        .await
        .expect("prepare orders table");
        tx.commit().await.expect("commit");
    }

    let mut smtp_cfg = SmtpSettings::new(&cfg.smtp_host, cfg.smtp_port);
    smtp_cfg.start_tls = false;
    smtp_cfg.max_connections = 10;
    let transport =
        Arc::new(SmtpTransport::new(smtp_cfg, "bench-smtp", None, None).expect("smtp cfg"));
    transport.start_transport().await.expect("smtp start");

    let limiter = Arc::new(
        ConcurrencyLimiter::new(limiter_cap, "db-write", Some(10.0), None, None).expect("limiter"),
    );
    let rate_limiter = Arc::new(
        TokenBucketRateLimiter::new(rate_per_sec, rate_cap, "ingress", None, None, None)
            .expect("rate_limiter"),
    );
    let writer = Arc::new(OutboxWriter::new(None));
    let sender = Arc::new(
        MailSender::new(transport.clone(), None, None, None, None, None, None, None)
            .expect("mail sender"),
    );
    let mail_queue = Arc::new(MailDeliveryQueue::new(writer, sender, None));
    let relay = Arc::new(
        OutboxRelay::new(
            engine.clone(),
            OutboxRelayConfig {
                batch_size: 50,
                poll_interval_seconds: 0.05,
                max_poll_interval_seconds: Some(1.0),
                handler_concurrency: relay_conc,
                ..Default::default()
            },
        )
        .expect("relay"),
    );
    mail_queue.register_with_relay(&relay).expect("register");
    if enable_relay {
        relay.start().await.expect("relay start");
    }

    let state = Arc::new(HttpBenchState {
        engine: engine.clone(),
        limiter,
        rate_limiter,
        mail_queue,
        from_addr: EmailAddress::new("noreply@argus-forge.local", None).expect("from"),
        to_addr: EmailAddress::new("bench@example.com", None).expect("to"),
    });

    let router = Router::new()
        .route("/healthz", get(http_healthz))
        .route("/admin/reset", post(http_admin_reset))
        .route("/orders", post(http_create_order))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .layer(middleware::from_fn(http_op_ctx_mw))
        .layer(middleware::from_fn(
            argus_forge::http_adapter::wire_egress_middleware,
        ))
        .with_state(state);

    let bind_addr: SocketAddr = format!("{}:{}", cfg.host, cfg.port)
        .parse()
        .expect("valid bind addr");
    let listener = TcpListener::bind(bind_addr).await.expect("bind");
    println!("RUST_HTTP_BACKEND_READY {}:{}", cfg.host, cfg.port);

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = signal::ctrl_c().await;
        })
        .await
        .expect("axum serve");

    if enable_relay {
        let _ = relay.stop().await;
    }
    let _ = transport.stop_transport().await;
    let _ = engine.stop_engine().await;
}

#[derive(Serialize)]
struct LoadgenSummary {
    concurrency: usize,
    completed: usize,
    errors: i64,
    elapsed_seconds: f64,
    throughput_rps: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

async fn run_loadgen(cfg: &CliArgs) {
    let addr: SocketAddr = tokio::net::lookup_host((cfg.host.as_str(), cfg.port))
        .await
        .expect("dns lookup")
        .next()
        .expect("valid target addr");
    let latencies = Arc::new(Mutex::new(Vec::<f64>::with_capacity(cfg.requests)));
    let errors_count = Arc::new(AtomicI64::new(0));
    let counter = Arc::new(AtomicI64::new(0));
    let deadline = if cfg.duration > 0.0 {
        Some(Instant::now() + Duration::from_secs_f64(cfg.duration))
    } else {
        None
    };

    let start = Instant::now();
    let mut handles = Vec::with_capacity(cfg.concurrency);
    for _ in 0..cfg.concurrency {
        let lats = latencies.clone();
        let errs = errors_count.clone();
        let ctr = counter.clone();
        let prefix = cfg.key_prefix.clone();
        let total_reqs = cfg.requests as i64;
        let reuse = cfg.reuse_keys as i64;
        let ratio = cfg.email_ratio;
        handles.push(tokio::spawn(async move {
            let Ok(stream) = TcpStream::connect(addr).await else {
                errs.fetch_add(1, Ordering::Relaxed);
                return;
            };
            let _ = stream.set_nodelay(true);
            let (rd, wr) = stream.into_split();
            let mut reader = BufReader::new(rd);
            let mut writer = BufWriter::new(wr);
            let mut resp_line = String::with_capacity(128);
            let mut local_lats = Vec::with_capacity(256);

            loop {
                if let Some(dl) = deadline
                    && Instant::now() >= dl
                {
                    break;
                }
                let idx = ctr.fetch_add(1, Ordering::Relaxed);
                if deadline.is_none() && idx >= total_reqs {
                    break;
                }
                let key_idx = if reuse > 0 { idx % reuse } else { idx };
                let send_email = ((idx % 10) as f64) < (ratio * 10.0);
                let line = format!(
                    "{{\"id\":\"{prefix}-{key_idx}\",\"sku\":\"plan-{}\",\"send_email\":{send_email}}}\n",
                    key_idx % 5
                );

                let t0 = Instant::now();
                if writer.write_all(line.as_bytes()).await.is_err()
                    || writer.flush().await.is_err()
                {
                    errs.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                resp_line.clear();
                match reader.read_line(&mut resp_line).await {
                    Ok(0) | Err(_) => {
                        errs.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    Ok(_) => {}
                }
                if resp_line.contains("\"error\"") {
                    errs.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                local_lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            lats.lock().extend_from_slice(&local_lats);
        }));
    }

    join_all(handles).await;
    let elapsed = start.elapsed().as_secs_f64();
    let mut lats = latencies.lock().clone();
    lats.sort_by(f64::total_cmp);
    let completed = lats.len();
    let summary = LoadgenSummary {
        concurrency: cfg.concurrency,
        completed,
        errors: errors_count.load(Ordering::Relaxed),
        elapsed_seconds: elapsed,
        throughput_rps: (completed as f64) / elapsed,
        p50_ms: pct(&lats, 0.50),
        p95_ms: pct(&lats, 0.95),
        p99_ms: pct(&lats, 0.99),
    };
    println!("{}", serde_json::to_string(&summary).expect("json"));
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cfg = parse_args();
    match cfg.mode.as_str() {
        "worker_pool" => run_worker_pool_bench().await,
        "bulk" => run_bulk_bench(&cfg.dsn, cfg.pgbouncer).await,
        "pagination" => run_pagination_bench(&cfg.dsn, cfg.pgbouncer).await,
        "smtp" => run_smtp_bench(&cfg.smtp_host, cfg.smtp_port).await,
        "e2e_server" => run_e2e_server(&cfg).await,
        "http_e2e_server" => run_http_e2e_server(&cfg).await,
        "loadgen" => run_loadgen(&cfg).await,
        other => {
            eprintln!("Unknown bench mode: {other}");
            std::process::exit(2);
        }
    }
}
