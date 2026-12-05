# MailTransport interface and pooled async SMTP implementation via aiosmtplib.
from __future__ import annotations

import asyncio
import math
import ssl
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

import aiosmtplib

from argus_forge.concurrency.limiter import ConcurrencyLimiter
from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context
from argus_forge.core.errors import ConfigurationError, ExternalDependencyError
from argus_forge.core.lifecycle import HealthReport, HealthStatus
from argus_forge.core.metrics import NOOP_METRICS, Metrics
from argus_forge.core.settings import EnvReader, SecretStr

from .classify import SmtpClassification, SmtpOutcome, classify_smtp_reply
from .message import EmailMessageData, build_mime_message


@dataclass(frozen=True, slots=True)
class SmtpSettings:
    host: str
    port: int = 587
    username: str | None = None
    password: SecretStr | None = None
    use_tls: bool = False
    start_tls: bool = True
    timeout_seconds: float = 15.0
    max_connections: int = 5
    max_connection_age_seconds: float = 300.0
    idle_check_seconds: float = 5.0
    ca_file: str | None = None
    client_cert: str | None = None
    client_key: str | None = None

    def __post_init__(self) -> None:
        if not self.host:
            raise ConfigurationError("SMTP host must be non-empty")
        if not (1 <= self.port <= 65535):
            raise ConfigurationError("SMTP port must be between 1 and 65535", details={"port": self.port})
        if self.use_tls and self.start_tls:
            raise ConfigurationError("use_tls and start_tls are mutually exclusive")
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ConfigurationError("timeout_seconds must be a finite number > 0")
        if self.max_connections < 1:
            raise ConfigurationError("max_connections must be >= 1")
        if not math.isfinite(self.max_connection_age_seconds) or self.max_connection_age_seconds <= 0:
            raise ConfigurationError("max_connection_age_seconds must be a finite number > 0")
        if not math.isfinite(self.idle_check_seconds) or self.idle_check_seconds < 0:
            raise ConfigurationError("idle_check_seconds must be a finite number >= 0")

    def build_tls_context(self) -> ssl.SSLContext | None:
        if not (self.use_tls or self.start_tls or self.ca_file or self.client_cert):
            return None
        ctx = ssl.create_default_context(cafile=self.ca_file)
        if self.client_cert:
            ctx.load_cert_chain(certfile=self.client_cert, keyfile=self.client_key)
        return ctx

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        prefix: str = "ARGUS_SMTP_",
    ) -> SmtpSettings:
        reader = EnvReader(env, prefix=prefix)
        username = reader.get_str("USERNAME", "") or None
        raw_pw = reader.get_str("PASSWORD", "")
        return cls(
            host=reader.require_str("HOST"),
            port=reader.get_int("PORT", 587, min_value=1),
            username=username,
            password=SecretStr(raw_pw) if raw_pw else None,
            use_tls=reader.get_bool("USE_TLS", False),
            start_tls=reader.get_bool("START_TLS", True),
            timeout_seconds=reader.get_float("TIMEOUT_SECONDS", 15.0, min_value=0.001),
            max_connections=reader.get_int("MAX_CONNECTIONS", 5, min_value=1),
            max_connection_age_seconds=reader.get_float("MAX_CONNECTION_AGE_SECONDS", 300.0, min_value=0.001),
            idle_check_seconds=reader.get_float("IDLE_CHECK_SECONDS", 5.0, min_value=0.0),
            ca_file=reader.get_str("CA_FILE", "") or None,
            client_cert=reader.get_str("CLIENT_CERT", "") or None,
            client_key=reader.get_str("CLIENT_KEY", "") or None,
        )


class SmtpTransportError(ExternalDependencyError):
    def __init__(
        self,
        message: str,
        *,
        classification: SmtpClassification,
        recipients: tuple[str, ...] = (),
        suppress_recipients: tuple[str, ...] = (),
        partial_success: bool = False,
    ) -> None:
        self.classification = classification
        self.recipients = recipients
        self.suppress_recipients = suppress_recipients
        self.partial_success = partial_success
        super().__init__(
            message,
            retryable=(classification.outcome == SmtpOutcome.RETRY),
            details={
                "smtp_code": classification.code,
                "enhanced_code": classification.enhanced_code,
                "outcome": str(classification.outcome),
                "reason": classification.reason,
                "suppress_recipients": list(suppress_recipients),
                "partial_success": partial_success,
            },
        )


@runtime_checkable
class MailTransport(Protocol):
    async def send(
        self,
        message: EmailMessageData,
        *,
        context: OperationContext | None = None,
    ) -> str: ...


@dataclass(slots=True)
class _PooledClient:
    client: aiosmtplib.SMTP
    created_at: float
    last_used_at: float = 0.0


class SmtpTransport:
    def __init__(
        self,
        settings: SmtpSettings,
        *,
        name: str = "smtp",
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        self._settings = settings
        self._name = name
        self._clock = clock
        self._metrics = metrics
        self._tls_context = settings.build_tls_context()
        self._limiter = ConcurrencyLimiter(
            settings.max_connections,
            name=f"{name}-pool",
            wait_timeout_seconds=settings.timeout_seconds,
            clock=clock,
            metrics=metrics,
        )
        self._pool: asyncio.Queue[_PooledClient] = asyncio.Queue(maxsize=settings.max_connections)
        self._closed = False

    @property
    def name(self) -> str:
        return self._name

    async def _connect(self) -> _PooledClient:
        client = aiosmtplib.SMTP(
            hostname=self._settings.host,
            port=self._settings.port,
            timeout=self._settings.timeout_seconds,
            use_tls=self._settings.use_tls,
            start_tls=self._settings.start_tls,
            tls_context=self._tls_context,
        )
        await client.connect()
        if self._settings.username is not None:
            pw = self._settings.password.get_secret_value() if self._settings.password is not None else ""
            await client.login(self._settings.username, pw)
        now = self._clock.monotonic()
        return _PooledClient(client=client, created_at=now, last_used_at=now)

    async def _close_quietly(self, client: aiosmtplib.SMTP) -> None:
        try:
            await client.quit()
        except Exception:
            client.close()

    async def _checkout(self) -> _PooledClient:
        now = self._clock.monotonic()
        while not self._pool.empty():
            entry = self._pool.get_nowait()
            age = now - entry.created_at
            if not entry.client.is_connected or age >= self._settings.max_connection_age_seconds:
                await self._close_quietly(entry.client)
                continue
            # Only spend a NOOP round-trip when the pooled connection has been idle beyond idle_check_seconds.
            if now - entry.last_used_at >= self._settings.idle_check_seconds:
                try:
                    await entry.client.noop()
                except Exception:
                    await self._close_quietly(entry.client)
                    continue
            return entry
        return await self._connect()

    def _release(self, entry: _PooledClient, *, healthy: bool) -> None:
        if not self._closed and healthy and entry.client.is_connected and not self._pool.full():
            self._pool.put_nowait(entry)
            return
        entry.client.close()

    async def start(self) -> None:
        self._closed = False
        entry = await self._connect()
        self._release(entry, healthy=True)

    async def stop(self) -> None:
        self._closed = True
        while not self._pool.empty():
            entry = self._pool.get_nowait()
            await self._close_quietly(entry.client)

    async def health_check(self) -> HealthReport:
        try:
            async with self._limiter.acquire():
                entry = await self._checkout()
                try:
                    await entry.client.noop()
                except Exception:
                    self._release(entry, healthy=False)
                    raise
                self._release(entry, healthy=True)
            return HealthReport(name=self._name, status=HealthStatus.HEALTHY)
        except Exception as exc:
            return HealthReport(
                name=self._name,
                status=HealthStatus.UNHEALTHY,
                details={"error": str(exc)},
            )

    def _classify_recipient_failures(
        self,
        failures: list[tuple[str, int, str]],
    ) -> tuple[SmtpClassification, tuple[str, ...]]:
        suppress: list[str] = []
        classifications: list[SmtpClassification] = []
        for recipient, code, msg in failures:
            cls = classify_smtp_reply(code, msg)
            classifications.append(cls)
            if cls.outcome == SmtpOutcome.SUPPRESS:
                suppress.append(recipient)

        # Prefer SUPPRESS -> PERMANENT -> RETRY priority if multiple recipients fail differently.
        chosen = classifications[0]
        for candidate in classifications:
            if candidate.outcome == SmtpOutcome.SUPPRESS:
                chosen = candidate
                break
            if candidate.outcome == SmtpOutcome.PERMANENT:
                chosen = candidate
        return chosen, tuple(suppress)

    async def send(
        self,
        message: EmailMessageData,
        *,
        context: OperationContext | None = None,
    ) -> str:
        ctx = get_current_context() if context is None else context
        if ctx is not None:
            ctx.check_active(clock=self._clock)

        try:
            mime = build_mime_message(message)
        except ValueError as exc:
            raise SmtpTransportError(
                f"Invalid email message: {exc}",
                classification=classify_smtp_reply(501, str(exc)),
                recipients=tuple(message.all_recipients),
            ) from exc

        async with self._limiter.acquire(context=ctx):
            effective_timeout = self._settings.timeout_seconds
            if ctx is not None:
                rem = ctx.remaining_seconds(clock=self._clock)
                if rem is not None:
                    effective_timeout = min(effective_timeout, rem)

            entry = await self._checkout()
            healthy = False
            try:
                recipient_errors, response_msg = await entry.client.send_message(
                    mime,
                    sender=message.sender.address,
                    recipients=message.all_recipients,
                    timeout=effective_timeout,
                )
                entry.last_used_at = self._clock.monotonic()
                healthy = True
                if recipient_errors:
                    failures = [
                        (addr, int(resp.code), str(resp.message))
                        for addr, resp in recipient_errors.items()
                    ]
                    classification, suppress_list = self._classify_recipient_failures(failures)
                    raise SmtpTransportError(
                        f"SMTP partial recipient refusal ({len(failures)} failed)",
                        classification=classification,
                        recipients=tuple(addr for addr, _, _ in failures),
                        suppress_recipients=suppress_list,
                        partial_success=True,
                    )
                self._metrics.increment("smtp_sent_total", tags={"transport": self._name})
                return str(response_msg)
            except aiosmtplib.SMTPRecipientsRefused as exc:
                # SMTPRecipientsRefused inherits from SMTPException (not SMTPResponseException) in aiosmtplib 5.x.
                healthy = entry.client.is_connected
                failures = [
                    (str(r.recipient), int(r.code), str(r.message))
                    for r in exc.recipients
                ]
                classification, suppress_list = (
                    self._classify_recipient_failures(failures)
                    if failures
                    else (classify_smtp_reply(550, str(exc)), ())
                )
                raise SmtpTransportError(
                    f"SMTP refused recipients: {exc}",
                    classification=classification,
                    recipients=tuple(addr for addr, _, _ in failures),
                    suppress_recipients=suppress_list,
                ) from exc
            except aiosmtplib.SMTPResponseException as exc:
                # Protocol-level 4xx/5xx errors keep the TCP/TLS connection alive for reuse unless 421.
                healthy = entry.client.is_connected and exc.code != 421
                classification = classify_smtp_reply(exc.code, exc.message)
                suppress_list = (
                    tuple(message.all_recipients)
                    if classification.outcome == SmtpOutcome.SUPPRESS and len(message.all_recipients) == 1
                    else ()
                )
                raise SmtpTransportError(
                    f"SMTP rejected message ({exc.code}): {exc.message}",
                    classification=classification,
                    recipients=tuple(message.all_recipients),
                    suppress_recipients=suppress_list,
                ) from exc
            except aiosmtplib.SMTPException as exc:
                classification = classify_smtp_reply(-1, str(exc))
                raise SmtpTransportError(
                    f"SMTP transport error: {exc}",
                    classification=classification,
                    recipients=tuple(message.all_recipients),
                ) from exc
            except ValueError as exc:
                # aiosmtplib validates addresses locally before I/O and raises ValueError on malformed inputs.
                healthy = entry.client.is_connected
                raise SmtpTransportError(
                    f"SMTP validation error: {exc}",
                    classification=classify_smtp_reply(501, str(exc)),
                    recipients=tuple(message.all_recipients),
                ) from exc
            finally:
                self._release(entry, healthy=healthy)


__all__ = [
    "MailTransport",
    "SmtpSettings",
    "SmtpTransport",
    "SmtpTransportError",
]
