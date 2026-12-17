# High-level email sender combining suppression filtering, rate limiting, circuit breaking, and retries.
from __future__ import annotations

from dataclasses import dataclass, replace

from argus_forge.concurrency.rate_limiter import RateLimiter
from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext
from argus_forge.core.logging import get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics
from argus_forge.resilience.backoff import ExponentialBackoff
from argus_forge.resilience.circuit_breaker import CircuitBreaker
from argus_forge.resilience.retry import RetryPolicy

from .classify import SmtpOutcome
from .message import EmailAddress, EmailMessageData
from .suppression import SuppressionReason, SuppressionStore
from .transport import MailTransport, SmtpTransportError

_logger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class SendResult:
    sent: bool
    message_id: str | None
    suppressed_recipients: tuple[str, ...] = ()


class MailSender:
    def __init__(
        self,
        transport: MailTransport,
        *,
        suppression_store: SuppressionStore | None = None,
        rate_limiter: RateLimiter | None = None,
        rate_limit_key: str = "smtp",
        circuit_breaker: CircuitBreaker | None = None,
        retry_policy: RetryPolicy | None = None,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        self._transport = transport
        self._suppression = suppression_store
        self._rate_limiter = rate_limiter
        self._rate_limit_key = rate_limit_key
        self._breaker = circuit_breaker
        self._retry_policy = (
            RetryPolicy(
                max_attempts=3,
                backoff=ExponentialBackoff(base_seconds=0.5, max_seconds=10.0),
                clock=clock,
                metrics=metrics,
            )
            if retry_policy is None
            else retry_policy
        )
        self._metrics = metrics

    async def _filter_suppressed(
        self,
        message: EmailMessageData,
    ) -> tuple[EmailMessageData | None, tuple[str, ...]]:
        if self._suppression is None:
            return message, ()

        suppressed: list[str] = []

        async def _keep(addrs: tuple[EmailAddress, ...]) -> tuple[EmailAddress, ...]:
            kept: list[EmailAddress] = []
            for addr in addrs:
                if await self._suppression.is_suppressed(addr.address):  # type: ignore[union-attr]
                    suppressed.append(addr.address)
                else:
                    kept.append(addr)
            return tuple(kept)

        kept_to = await _keep(tuple(message.to))
        kept_cc = await _keep(tuple(message.cc))
        kept_bcc = await _keep(tuple(message.bcc))

        if not kept_to and not kept_cc and not kept_bcc:
            return None, tuple(suppressed)

        # If all 'to' addresses were suppressed but cc/bcc remain, keep delivery valid by promoting first remaining.
        if not kept_to:
            promoted = kept_cc[0] if kept_cc else kept_bcc[0]
            kept_to = (promoted,)
            if kept_cc:
                kept_cc = kept_cc[1:]
            else:
                kept_bcc = kept_bcc[1:]

        filtered = replace(message, to=kept_to, cc=kept_cc, bcc=kept_bcc)
        return filtered, tuple(suppressed)

    async def _send_once(self, message: EmailMessageData, *, context: OperationContext | None) -> str:
        if self._rate_limiter is not None:
            await self._rate_limiter.acquire(self._rate_limit_key, wait=True, context=context)

        async def _call_transport() -> str:
            return await self._transport.send(message, context=context)

        if self._breaker is not None:
            return await self._breaker.call(_call_transport)
        return await _call_transport()

    async def send(
        self,
        message: EmailMessageData,
        *,
        context: OperationContext | None = None,
    ) -> SendResult:
        filtered, suppressed = await self._filter_suppressed(message)
        if suppressed:
            self._metrics.increment("mail_suppressed_skipped_total", float(len(suppressed)))
        if filtered is None:
            _logger.info("Skipped email because all recipients are suppressed")
            return SendResult(sent=False, message_id=None, suppressed_recipients=suppressed)

        try:
            response = await self._retry_policy.execute(
                lambda: self._send_once(filtered, context=context),
                context=context,
            )
        except SmtpTransportError as exc:
            if self._suppression is not None:
                # Suppress every hard-bounced address reported by SMTPRecipientsRefused or partial refusal.
                to_suppress = list(exc.suppress_recipients)
                if (
                    not to_suppress
                    and exc.classification.outcome == SmtpOutcome.SUPPRESS
                    and len(filtered.all_recipients) == 1
                ):
                    to_suppress = list(filtered.all_recipients)
                for bad_addr in to_suppress:
                    await self._suppression.suppress(
                        bad_addr,
                        reason=SuppressionReason.HARD_BOUNCE,
                        detail=str(exc),
                    )
            raise

        self._metrics.increment("mail_delivered_total")
        return SendResult(sent=True, message_id=response, suppressed_recipients=suppressed)


__all__ = [
    "MailSender",
    "SendResult",
]
