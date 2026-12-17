use std::sync::Arc;

use crate::concurrency::RateLimiter;
use crate::core::clock::{Clock, default_clock};
use crate::core::context::OperationContext;
use crate::core::errors::ArgusResult;
use crate::core::metrics::{Metrics, noop_metrics};
use crate::resilience::{CircuitBreaker, ExponentialBackoff, RetryPolicy};

use super::message::{EmailAddress, EmailMessageData};
use super::suppression::{SuppressionReason, SuppressionStore};
use super::transport::MailTransport;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendResult {
    pub sent: bool,
    pub message_id: Option<String>,
    pub suppressed_recipients: Vec<String>,
}

/// High-level email sender composing suppression filtering, rate limiting,
/// circuit breaking, retries, and automatic hard-bounce suppression.
pub struct MailSender {
    transport: Arc<dyn MailTransport>,
    suppression: Option<Arc<dyn SuppressionStore>>,
    rate_limiter: Option<Arc<dyn RateLimiter>>,
    rate_limit_key: String,
    breaker: Option<Arc<CircuitBreaker>>,
    retry_policy: RetryPolicy,
    metrics: Arc<dyn Metrics>,
}

impl MailSender {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        transport: Arc<dyn MailTransport>,
        suppression_store: Option<Arc<dyn SuppressionStore>>,
        rate_limiter: Option<Arc<dyn RateLimiter>>,
        rate_limit_key: Option<&str>,
        circuit_breaker: Option<Arc<CircuitBreaker>>,
        retry_policy: Option<RetryPolicy>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        let clk = clock.unwrap_or_else(default_clock);
        let met = metrics.unwrap_or_else(noop_metrics);
        let policy = match retry_policy {
            Some(p) => p,
            None => RetryPolicy::new(
                3,
                Arc::new(ExponentialBackoff::new(0.5, 10.0, 2.0, true, None)?),
                None,
                Some(clk),
                Some(met.clone()),
            )?,
        };
        Ok(Self {
            transport,
            suppression: suppression_store,
            rate_limiter,
            rate_limit_key: rate_limit_key.unwrap_or("smtp").to_owned(),
            breaker: circuit_breaker,
            retry_policy: policy,
            metrics: met,
        })
    }

    async fn filter_suppressed(
        &self,
        message: &EmailMessageData,
    ) -> ArgusResult<(Option<EmailMessageData>, Vec<String>)> {
        let Some(store) = &self.suppression else {
            return Ok((Some(message.clone()), Vec::new()));
        };

        let mut suppressed = Vec::new();

        async fn keep_list(
            addrs: &[EmailAddress],
            store: &dyn SuppressionStore,
            suppressed: &mut Vec<String>,
        ) -> ArgusResult<Vec<EmailAddress>> {
            let mut kept = Vec::with_capacity(addrs.len());
            for addr in addrs {
                if store.is_suppressed(&addr.address).await? {
                    suppressed.push(addr.address.clone());
                } else {
                    kept.push(addr.clone());
                }
            }
            Ok(kept)
        }

        let mut kept_to = keep_list(&message.to, &**store, &mut suppressed).await?;
        let mut kept_cc = keep_list(&message.cc, &**store, &mut suppressed).await?;
        let mut kept_bcc = keep_list(&message.bcc, &**store, &mut suppressed).await?;

        if kept_to.is_empty() && kept_cc.is_empty() && kept_bcc.is_empty() {
            return Ok((None, suppressed));
        }

        if kept_to.is_empty() {
            if !kept_cc.is_empty() {
                kept_to.push(kept_cc.remove(0));
            } else {
                kept_to.push(kept_bcc.remove(0));
            }
        }

        let mut filtered = message.clone();
        filtered.to = kept_to;
        filtered.cc = kept_cc;
        filtered.bcc = kept_bcc;
        Ok((Some(filtered), suppressed))
    }

    async fn send_once(
        &self,
        message: &EmailMessageData,
        context: Option<OperationContext>,
    ) -> ArgusResult<String> {
        if let Some(rl) = &self.rate_limiter {
            rl.acquire(&self.rate_limit_key, 1.0, true, context.clone())
                .await?;
        }
        match &self.breaker {
            Some(cb) => {
                cb.call(|| self.transport.send(message, context.clone()))
                    .await
            }
            None => self.transport.send(message, context).await,
        }
    }

    pub async fn send(
        &self,
        message: &EmailMessageData,
        context: Option<OperationContext>,
    ) -> ArgusResult<SendResult> {
        let (filtered_opt, suppressed) = self.filter_suppressed(message).await?;
        if !suppressed.is_empty() {
            self.metrics.increment(
                "mail_suppressed_skipped_total",
                suppressed.len() as f64,
                None,
            );
        }
        let Some(filtered) = filtered_opt else {
            return Ok(SendResult {
                sent: false,
                message_id: None,
                suppressed_recipients: suppressed,
            });
        };

        let response = match self
            .retry_policy
            .execute(context.clone(), || {
                self.send_once(&filtered, context.clone())
            })
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                if let Some(store) = &self.suppression {
                    let mut to_suppress: Vec<String> = err
                        .details
                        .get("suppress_recipients")
                        .and_then(|v| v.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|item| item.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    let is_suppress = err
                        .details
                        .get("outcome")
                        .and_then(|v| v.as_str())
                        .is_some_and(|o| o == "SUPPRESS");
                    if to_suppress.is_empty() && is_suppress && filtered.all_recipients().len() == 1
                    {
                        to_suppress = filtered.all_recipients();
                    }
                    let detail_str = err.to_string();
                    for bad_addr in to_suppress {
                        let _ = store
                            .suppress(&bad_addr, SuppressionReason::HardBounce, Some(&detail_str))
                            .await;
                    }
                }
                return Err(err);
            }
        };

        self.metrics.increment("mail_delivered_total", 1.0, None);
        Ok(SendResult {
            sent: true,
            message_id: Some(response),
            suppressed_recipients: suppressed,
        })
    }
}
