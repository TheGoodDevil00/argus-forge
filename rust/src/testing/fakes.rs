use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::core::clock::Clock;
use crate::core::context::OperationContext;
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::Metrics;
use crate::mail::{EmailMessageData, MailTransport};

#[derive(Debug)]
struct VirtualWaiter {
    wake_at_bits: u64,
    wake_at: f64,
    seq: u64,
    tx: oneshot::Sender<()>,
}

impl PartialEq for VirtualWaiter {
    fn eq(&self, other: &Self) -> bool {
        self.wake_at_bits == other.wake_at_bits && self.seq == other.seq
    }
}

impl Eq for VirtualWaiter {}

impl PartialOrd for VirtualWaiter {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VirtualWaiter {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.wake_at
            .total_cmp(&other.wake_at)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

struct ClockInner {
    monotonic: f64,
    utc: DateTime<Utc>,
    seq: u64,
    waiters: BinaryHeap<Reverse<VirtualWaiter>>,
    sleep_history: Vec<f64>,
}

/// Deterministic virtual clock for unit, conformance, and stress tests.
pub struct FakeClock {
    manual_advance: bool,
    inner: Mutex<ClockInner>,
}

impl FakeClock {
    #[must_use]
    pub fn new(
        monotonic_start: f64,
        utc_start: Option<DateTime<Utc>>,
        manual_advance: bool,
    ) -> Self {
        let default_utc = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        Self {
            manual_advance,
            inner: Mutex::new(ClockInner {
                monotonic: monotonic_start,
                utc: utc_start.unwrap_or(default_utc),
                seq: 0,
                waiters: BinaryHeap::new(),
                sleep_history: Vec::new(),
            }),
        }
    }

    pub fn advance(&self, seconds: f64) {
        let mut to_wake = Vec::new();
        {
            let mut st = self.inner.lock();
            st.monotonic += seconds;
            let ns = (seconds * 1_000_000_000.0).round() as i64;
            st.utc += ChronoDuration::nanoseconds(ns);
            while let Some(Reverse(top)) = st.waiters.peek() {
                if top.wake_at <= st.monotonic {
                    let Reverse(w) = st.waiters.pop().expect("peeked");
                    to_wake.push(w.tx);
                } else {
                    break;
                }
            }
        }
        for tx in to_wake {
            let _ = tx.send(());
        }
    }

    #[must_use]
    pub fn sleep_history(&self) -> Vec<f64> {
        self.inner.lock().sleep_history.clone()
    }
}

#[async_trait]
impl Clock for FakeClock {
    fn monotonic(&self) -> f64 {
        self.inner.lock().monotonic
    }

    fn utc_now(&self) -> DateTime<Utc> {
        self.inner.lock().utc
    }

    fn supports_virtual_timers(&self) -> bool {
        self.manual_advance
    }

    async fn sleep(&self, seconds: f64) {
        let rx_opt = {
            let mut st = self.inner.lock();
            st.sleep_history.push(seconds);
            if !self.manual_advance {
                if seconds > 0.0 {
                    st.monotonic += seconds;
                    let ns = (seconds * 1_000_000_000.0).round() as i64;
                    st.utc += ChronoDuration::nanoseconds(ns);
                }
                None
            } else if seconds <= 0.0 {
                None
            } else {
                let (tx, rx) = oneshot::channel();
                st.seq += 1;
                let seq = st.seq;
                let wake_at = st.monotonic + seconds;
                st.waiters.push(Reverse(VirtualWaiter {
                    wake_at_bits: wake_at.to_bits(),
                    wake_at,
                    seq,
                    tx,
                }));
                Some(rx)
            }
        };

        if let Some(rx) = rx_opt {
            let _ = rx.await;
        } else {
            tokio::task::yield_now().await;
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecordedMetric {
    pub name: String,
    pub value: f64,
    pub tags: BTreeMap<String, String>,
}

/// Thread-safe in-memory [`Metrics`] recorder for verifying telemetry emissions.
#[derive(Debug, Default)]
pub struct FakeMetrics {
    pub counters: Mutex<Vec<RecordedMetric>>,
    pub gauges: Mutex<Vec<RecordedMetric>>,
    pub observations: Mutex<Vec<RecordedMetric>>,
}

impl FakeMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn to_tags(tags: Option<&[(&str, &str)]>) -> BTreeMap<String, String> {
        tags.map(|slice| {
            slice
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        })
        .unwrap_or_default()
    }

    #[must_use]
    pub fn count(&self, name: &str) -> f64 {
        self.counters
            .lock()
            .iter()
            .filter(|m| m.name == name)
            .map(|m| m.value)
            .sum()
    }
}

impl Metrics for FakeMetrics {
    fn increment(&self, name: &str, value: f64, tags: Option<&[(&str, &str)]>) {
        self.counters.lock().push(RecordedMetric {
            name: name.to_owned(),
            value,
            tags: Self::to_tags(tags),
        });
    }

    fn gauge(&self, name: &str, value: f64, tags: Option<&[(&str, &str)]>) {
        self.gauges.lock().push(RecordedMetric {
            name: name.to_owned(),
            value,
            tags: Self::to_tags(tags),
        });
    }

    fn observe(&self, name: &str, value: f64, tags: Option<&[(&str, &str)]>) {
        self.observations.lock().push(RecordedMetric {
            name: name.to_owned(),
            value,
            tags: Self::to_tags(tags),
        });
    }
}

/// Scriptable fake [`MailTransport`] for testing `MailSender` and `MailDeliveryQueue` without SMTP I/O.
#[derive(Default)]
pub struct FakeMailTransport {
    pub sent_messages: Mutex<Vec<EmailMessageData>>,
    scripted_errors: Mutex<VecDeque<ArgusError>>,
}

impl FakeMailTransport {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fail_next(&self, err: ArgusError) {
        self.scripted_errors.lock().push_back(err);
    }

    #[must_use]
    pub fn sent_count(&self) -> usize {
        self.sent_messages.lock().len()
    }
}

#[async_trait]
impl MailTransport for FakeMailTransport {
    async fn send(
        &self,
        message: &EmailMessageData,
        _context: Option<OperationContext>,
    ) -> ArgusResult<String> {
        if let Some(err) = self.scripted_errors.lock().pop_front() {
            return Err(err);
        }
        let mut sent = self.sent_messages.lock();
        sent.push(message.clone());
        Ok(format!("250 OK fake-msg-{}", sent.len()))
    }
}
