use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::oneshot;
use uuid::Uuid;

use argus_forge::testing::FakeClock;
use argus_forge::{
    ArgusError, BackoffStrategy, CircuitBreaker, Clock, CursorDirection, CursorValue,
    DecorrelatedJitterBackoff, ErrorCode, ExponentialBackoff, FixedBackoff, RateLimiter,
    TokenBucketRateLimiter, classify_smtp_reply, compute_request_hash, decode_cursor,
    encode_cursor, http_status_for_code,
};

fn conformance_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("repo root")
        .join("spec")
        .join("conformance")
}

fn load_vectors(filename: &str) -> Value {
    let path = conformance_dir().join(filename);
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("failed to parse {}: {e}", path.display()))
}

#[test]
fn conformance_errors_vectors() {
    let data = load_vectors("errors.vectors.json");
    let cases = data["cases"].as_array().expect("cases array");
    let mut seen = HashSet::new();

    for case in cases {
        let code_str = case["code"].as_str().expect("code string");
        let code = ErrorCode::parse(code_str).expect("valid ErrorCode");
        seen.insert(code);
        let expected_retryable = case["default_retryable"].as_bool().expect("bool");
        let expected_status = case["http_status"].as_u64().expect("u64") as u16;
        assert_eq!(
            code.default_retryable(),
            expected_retryable,
            "default_retryable mismatch for {code_str}"
        );
        assert_eq!(
            http_status_for_code(code),
            expected_status,
            "http_status mismatch for {code_str}"
        );
    }

    // Verify every single ErrorCode variant is covered by errors.vectors.json.
    let all_codes = [
        ErrorCode::Unknown,
        ErrorCode::Configuration,
        ErrorCode::Timeout,
        ErrorCode::Canceled,
        ErrorCode::Backpressure,
        ErrorCode::RateLimit,
        ErrorCode::CircuitOpen,
        ErrorCode::RetryExhausted,
        ErrorCode::Conflict,
        ErrorCode::NotFound,
        ErrorCode::IdempotencyConflict,
        ErrorCode::ExternalDependency,
    ];
    for code in all_codes {
        assert!(
            seen.contains(&code),
            "missing ErrorCode {code:?} in vectors"
        );
    }
    assert_eq!(seen.len(), all_codes.len());
}

#[test]
fn conformance_retry_backoff_vectors() {
    let data = load_vectors("retry-backoff.vectors.json");
    let vectors = data["vectors"].as_array().expect("vectors array");

    for vec in vectors {
        let name = vec["name"].as_str().unwrap_or("");
        let strategy_name = vec["strategy"].as_str().expect("strategy");
        let cfg = &vec["config"];
        let strategy: Box<dyn BackoffStrategy> = match strategy_name {
            "fixed" => {
                Box::new(FixedBackoff::new(cfg["delay_seconds"].as_f64().unwrap()).expect("fixed"))
            }
            "exponential" => Box::new(
                ExponentialBackoff::new(
                    cfg["base_seconds"].as_f64().unwrap(),
                    cfg["max_seconds"].as_f64().unwrap(),
                    cfg["multiplier"].as_f64().unwrap(),
                    cfg["jitter"].as_bool().unwrap(),
                    cfg.get("seed").and_then(Value::as_u64),
                )
                .expect("exponential"),
            ),
            "decorrelated_jitter" => Box::new(
                DecorrelatedJitterBackoff::new(
                    cfg["base_seconds"].as_f64().unwrap(),
                    cfg["max_seconds"].as_f64().unwrap(),
                    cfg.get("seed").and_then(Value::as_u64),
                )
                .expect("decorrelated"),
            ),
            other => panic!("unknown strategy {other}"),
        };

        let mut prev_delay: Option<f64> = None;
        for case in vec["cases"].as_array().expect("cases") {
            let attempt = case["attempt"].as_u64().unwrap() as usize;
            let delay = strategy
                .next_delay(attempt, prev_delay)
                .expect("next_delay");
            prev_delay = Some(delay);

            if let Some(expected) = case.get("expected").and_then(Value::as_f64) {
                assert!(
                    (delay - expected).abs() < 1e-9,
                    "{name} attempt={attempt}: got {delay}, expected {expected}"
                );
            } else {
                let min = case["min"].as_f64().unwrap();
                let max = case["max"].as_f64().unwrap();
                assert!(
                    delay >= min && delay <= max,
                    "{name} attempt={attempt}: got {delay} not in [{min}, {max}]"
                );
            }
        }
    }
}

#[tokio::test]
async fn conformance_circuit_breaker_vectors() {
    let data = load_vectors("circuit-breaker.vectors.json");
    let scenarios = data["scenarios"].as_array().expect("scenarios array");

    for scenario in scenarios {
        let s_name = scenario["name"].as_str().unwrap_or("unnamed");
        let cfg = &scenario["config"];
        let clock = Arc::new(FakeClock::new(0.0, None, false));
        let breaker = Arc::new(
            CircuitBreaker::new(
                s_name,
                cfg["failure_threshold"].as_u64().unwrap() as usize,
                cfg["recovery_timeout_seconds"].as_f64().unwrap(),
                cfg["success_threshold"].as_u64().unwrap() as usize,
                cfg["half_open_max_calls"].as_u64().unwrap() as usize,
                None,
                Some(clock.clone()),
                None,
            )
            .expect("breaker"),
        );

        struct ActiveProbe {
            gate_tx: Option<oneshot::Sender<String>>,
            handle: tokio::task::JoinHandle<Result<(), ArgusError>>,
        }

        let mut probes: HashMap<String, ActiveProbe> = HashMap::new();

        for step in scenario["steps"].as_array().expect("steps") {
            let action = step["action"].as_str().unwrap();
            match action {
                "advance" => {
                    let secs = step["seconds"].as_f64().unwrap();
                    clock.advance(secs);
                    let expected_state = step["expected_state"].as_str().unwrap();
                    assert_eq!(breaker.state().as_str(), expected_state, "{s_name} {step}");
                }
                "call" => {
                    let outcome = step["outcome"].as_str().unwrap().to_owned();
                    let res = breaker
                        .call(|| async move {
                            match outcome.as_str() {
                                "ok" => Ok(()),
                                "transient_error" => {
                                    Err(ArgusError::external_dependency("transient"))
                                }
                                _ => Err(ArgusError::configuration("permanent")),
                            }
                        })
                        .await;
                    let allowed = !matches!(res, Err(ref e) if e.code == ErrorCode::CircuitOpen);
                    let expected_allowed = step["expected_allowed"].as_bool().unwrap();
                    let expected_state = step["expected_state"].as_str().unwrap();
                    assert_eq!(allowed, expected_allowed, "{s_name} {step}");
                    assert_eq!(breaker.state().as_str(), expected_state, "{s_name} {step}");
                }
                "start_probe" => {
                    let probe_id = step["probe_id"].as_str().unwrap().to_owned();
                    let (gate_tx, gate_rx) = oneshot::channel::<String>();
                    let (started_tx, started_rx) = oneshot::channel::<bool>();
                    let b_clone = breaker.clone();

                    let handle = tokio::spawn(async move {
                        let mut started_tx = Some(started_tx);
                        b_clone
                            .call(|| async move {
                                if let Some(tx) = started_tx.take() {
                                    let _ = tx.send(true);
                                }
                                let outcome = gate_rx.await.unwrap_or_else(|_| "ok".to_owned());
                                match outcome.as_str() {
                                    "ok" => Ok(()),
                                    "transient_error" => {
                                        Err(ArgusError::external_dependency("transient"))
                                    }
                                    _ => Err(ArgusError::configuration("permanent")),
                                }
                            })
                            .await
                    });

                    // Allow spawned task either to enter closure (started_tx) or fail fast (handle finishes).
                    let allowed = tokio::select! {
                        Ok(true) = started_rx => true,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
                            !handle.is_finished()
                        }
                    };
                    let expected_allowed = step["expected_allowed"].as_bool().unwrap();
                    let expected_state = step["expected_state"].as_str().unwrap();
                    assert_eq!(allowed, expected_allowed, "{s_name} {step}");
                    assert_eq!(breaker.state().as_str(), expected_state, "{s_name} {step}");

                    if allowed {
                        probes.insert(
                            probe_id,
                            ActiveProbe {
                                gate_tx: Some(gate_tx),
                                handle,
                            },
                        );
                    } else {
                        let _ = handle.await;
                    }
                }
                "cancel_probe" => {
                    let probe_id = step["probe_id"].as_str().unwrap();
                    let p = probes.remove(probe_id).expect("probe exists");
                    p.handle.abort();
                    let _ = p.handle.await;
                    let expected_state = step["expected_state"].as_str().unwrap();
                    assert_eq!(breaker.state().as_str(), expected_state, "{s_name} {step}");
                }
                "finish_probe" => {
                    let probe_id = step["probe_id"].as_str().unwrap();
                    let outcome = step["outcome"].as_str().unwrap().to_owned();
                    let mut p = probes.remove(probe_id).expect("probe exists");
                    if let Some(tx) = p.gate_tx.take() {
                        let _ = tx.send(outcome);
                    }
                    let _ = p.handle.await;
                    let expected_state = step["expected_state"].as_str().unwrap();
                    assert_eq!(breaker.state().as_str(), expected_state, "{s_name} {step}");
                }
                other => panic!("unsupported breaker action {other}"),
            }
        }
    }
}

#[tokio::test]
async fn conformance_rate_limiter_vectors() {
    let data = load_vectors("rate-limiter.vectors.json");
    let cfg = &data["config"];
    let clock = Arc::new(FakeClock::new(0.0, None, false));
    let limiter = TokenBucketRateLimiter::new(
        cfg["rate_per_second"].as_f64().unwrap(),
        cfg["capacity"].as_f64().unwrap(),
        "conformance",
        None,
        Some(clock.clone()),
        None,
    )
    .expect("limiter");

    for step in data["steps"].as_array().expect("steps") {
        let target_t = step["at"].as_f64().unwrap();
        let delta = target_t - clock.monotonic();
        clock.advance(delta);

        let key = step["key"].as_str().unwrap();
        let tokens = step["tokens"].as_f64().unwrap();
        let decision = limiter.allow(key, tokens).await.expect("allow");

        assert_eq!(
            decision.allowed,
            step["expected_allowed"].as_bool().unwrap(),
            "{step}"
        );
        assert!(
            (decision.remaining - step["expected_remaining"].as_f64().unwrap()).abs() < 1e-6,
            "{step} got {:?}",
            decision
        );
        assert!(
            (decision.retry_after_seconds - step["expected_retry_after"].as_f64().unwrap()).abs()
                < 1e-6,
            "{step} got {:?}",
            decision
        );
    }
}

fn hydrate_cursor_value(raw: &Value) -> CursorValue {
    match raw {
        Value::Null => CursorValue::Null,
        Value::Bool(b) => CursorValue::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CursorValue::Int(i)
            } else {
                CursorValue::Float(n.as_f64().unwrap())
            }
        }
        Value::String(s) => CursorValue::String(s.clone()),
        Value::Object(map) => {
            let tag = map.get("type").and_then(Value::as_str).expect("type");
            let val = map.get("value").and_then(Value::as_str).expect("value");
            match tag {
                "datetime" => CursorValue::DateTime(DateTime::parse_from_rfc3339(val).unwrap()),
                "date" => CursorValue::Date(NaiveDate::parse_from_str(val, "%Y-%m-%d").unwrap()),
                "uuid" => CursorValue::Uuid(Uuid::parse_str(val).unwrap()),
                "decimal" => CursorValue::Decimal(val.parse::<Decimal>().unwrap()),
                other => panic!("unknown tag {other}"),
            }
        }
        _ => panic!("unsupported cursor value {raw}"),
    }
}

#[test]
fn conformance_keyset_pagination_vectors() {
    let data = load_vectors("keyset-pagination.vectors.json");
    for item in data["round_trips"].as_array().expect("round_trips") {
        let direction = CursorDirection::parse(item["direction"].as_str().unwrap()).unwrap();
        let directions: Option<Vec<CursorDirection>> =
            item.get("directions").and_then(Value::as_array).map(|arr| {
                arr.iter()
                    .map(|d| CursorDirection::parse(d.as_str().unwrap()).unwrap())
                    .collect()
            });
        let values: Vec<CursorValue> = item["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(hydrate_cursor_value)
            .collect();

        let encoded =
            encode_cursor(&values, direction, directions.as_deref()).expect("encode_cursor");
        if let Some(expected_cursor) = item.get("expected_cursor").and_then(Value::as_str) {
            assert_eq!(encoded, expected_cursor, "cursor mismatch for {item}");
        }
        let decoded = decode_cursor(&encoded).expect("decode_cursor");
        assert_eq!(decoded.values, values);
        assert_eq!(decoded.direction, direction);
        if let Some(dirs) = directions {
            assert_eq!(decoded.directions, dirs);
        }
    }

    for bad in data["invalid_cursors"].as_array().expect("invalid_cursors") {
        let bad_str = bad.as_str().unwrap();
        let err = decode_cursor(bad_str).expect_err(&format!("expected error for {bad_str:?}"));
        assert_eq!(err.code, ErrorCode::Configuration, "bad cursor {bad_str:?}");
    }
}

#[test]
fn conformance_smtp_classify_vectors() {
    let data = load_vectors("smtp-classify.vectors.json");
    for case in data["cases"].as_array().expect("cases") {
        let code = case["code"].as_i64().unwrap() as i32;
        let enhanced = case["enhanced"].as_str();
        let message = case["message"].as_str().unwrap();
        let expected = case["expected"].as_str().unwrap();
        let cls = classify_smtp_reply(code, message, enhanced);
        assert_eq!(cls.outcome.as_str(), expected, "case: {case}");
    }
}

#[test]
fn conformance_idempotency_vectors() {
    let data = load_vectors("idempotency.vectors.json");
    for case in data["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().unwrap();
        let expected = case["expected_sha256"].as_str().unwrap();
        let digest = compute_request_hash(&case["payload"]).expect("compute_request_hash");
        assert_eq!(digest, expected, "hash mismatch for case {name}");
    }
}
