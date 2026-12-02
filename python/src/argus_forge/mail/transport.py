# MailTransport interface and pooled async SMTP implementation via aiosmtplib.
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

import aiosmtplib

from argus_forge.concurrency.limiter import ConcurrencyLimiter
from argus_forge.core.clock import DEFAULT_CLOCK, Clock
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

    def __post_init__(self) -> None:
        if not self.host:
            raise ConfigurationError("SMTP host must be non-empty")
        if not (1 <= self.port <= 65535):
            raise ConfigurationError("SMTP port must be between 1 and 65535", details={"port": self.port})
        if self.use_tls and self.start_tls:
            raise ConfigurationError("use_tls and start_tls are mutually exclusive")
        if self.timeout_seconds <= 0:
            raise ConfigurationError("timeout_seconds must be > 0")
        if self.max_connections < 1:
            raise ConfigurationError("max_connections must be >= 1")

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
        )


class SmtpTransportError(ExternalDependencyError):
    def __init__(
        self,
        message: str,
        *,
        classification: SmtpClassification,
        recipients: tuple[str, ...] = (),
    ) -> None:
        self.classification = classification
        self.recipients = recipients
        super().__init__(
            message,
            retryable=(classification.outcome == SmtpOutcome.RETRY),
            details={
                "smtp_code": classification.code,
                "enhanced_code": classification.enhanced_code,
                "outcome": str(classification.outcome),
                "reason": classification.reason,
            },
        )


@runtime_checkable
class MailTransport(Protocol):
    async def send(self, message: EmailMessageData) -> str: ...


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
        self._metrics = metrics
        self._limiter = ConcurrencyLimiter(
            settings.max_connections,
            name=f"{name}-pool",
            wait_timeout_seconds=settings.timeout_seconds,
            clock=clock,
            metrics=metrics,
        )
        self._pool: asyncio.Queue[aiosmtplib.SMTP] = asyncio.Queue(maxsize=settings.max_connections)

    @property
    def name(self) -> str:
        return self._name

    async def _connect(self) -> aiosmtplib.SMTP:
        client = aiosmtplib.SMTP(
            hostname=self._settings.host,
            port=self._settings.port,
            timeout=self._settings.timeout_seconds,
            use_tls=self._settings.use_tls,
            start_tls=self._settings.start_tls,
        )
        await client.connect()
        if self._settings.username is not None:
            pw = self._settings.password.get_secret_value() if self._settings.password is not None else ""
            await client.login(self._settings.username, pw)
        return client

    async def _close_quietly(self, client: aiosmtplib.SMTP) -> None:
        try:
            await client.quit()
        except Exception:
            client.close()

    async def _checkout(self) -> aiosmtplib.SMTP:
        while not self._pool.empty():
            client = self._pool.get_nowait()
            if client.is_connected:
                return client
            await self._close_quietly(client)
        return await self._connect()

    def _release(self, client: aiosmtplib.SMTP, *, healthy: bool) -> None:
        if healthy and client.is_connected and not self._pool.full():
            self._pool.put_nowait(client)
            return
        client.close()

    async def start(self) -> None:
        client = await self._connect()
        self._release(client, healthy=True)

    async def stop(self) -> None:
        while not self._pool.empty():
            client = self._pool.get_nowait()
            await self._close_quietly(client)

    async def health_check(self) -> HealthReport:
        try:
            async with self._limiter.acquire():
                client = await self._checkout()
                try:
                    await client.noop()
                except Exception:
                    self._release(client, healthy=False)
                    raise
                self._release(client, healthy=True)
            return HealthReport(name=self._name, status=HealthStatus.HEALTHY)
        except Exception as exc:
            return HealthReport(
                name=self._name,
                status=HealthStatus.UNHEALTHY,
                details={"error": str(exc)},
            )

    async def send(self, message: EmailMessageData) -> str:
        mime = build_mime_message(message)
        async with self._limiter.acquire():
            client = await self._checkout()
            healthy = False
            try:
                _, response_msg = await client.send_message(
                    mime,
                    sender=message.sender.address,
                    recipients=message.all_recipients,
                )
                healthy = True
                self._metrics.increment("smtp_sent_total", tags={"transport": self._name})
                return str(response_msg)
            except aiosmtplib.SMTPResponseException as exc:
                # Protocol-level 4xx/5xx errors keep the TCP/TLS connection alive for reuse.
                healthy = client.is_connected and exc.code != 421
                classification = classify_smtp_reply(exc.code, exc.message)
                raise SmtpTransportError(
                    f"SMTP rejected message ({exc.code}): {exc.message}",
                    classification=classification,
                    recipients=tuple(message.all_recipients),
                ) from exc
            except aiosmtplib.SMTPException as exc:
                classification = classify_smtp_reply(-1, str(exc))
                raise SmtpTransportError(
                    f"SMTP transport error: {exc}",
                    classification=classification,
                    recipients=tuple(message.all_recipients),
                ) from exc
            finally:
                self._release(client, healthy=healthy)


__all__ = [
    "MailTransport",
    "SmtpSettings",
    "SmtpTransport",
    "SmtpTransportError",
]
