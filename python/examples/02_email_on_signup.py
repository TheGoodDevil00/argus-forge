# Example 02: Enqueue a templated signup email inside the DB transaction and deliver via SMTP.
from __future__ import annotations

import asyncio
import os

from argus_forge.concurrency.rate_limiter import TokenBucketRateLimiter
from argus_forge.core.settings import SecretStr
from argus_forge.db.engine import DatabaseEngine, DatabaseSettings
from argus_forge.db.outbox import OutboxRelay, OutboxWriter, outbox_events_table
from argus_forge.db.session import session_scope
from argus_forge.mail.delivery import MailDeliveryQueue
from argus_forge.mail.message import EmailAddress, EmailMessageData
from argus_forge.mail.sender import MailSender
from argus_forge.mail.suppression import InMemorySuppressionStore
from argus_forge.mail.templates import TemplateRenderer
from argus_forge.mail.transport import SmtpSettings, SmtpTransport


async def main() -> None:
    dsn = os.getenv("ARGUS_DB_DSN", "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge")
    smtp_host = os.getenv("ARGUS_SMTP_HOST", "localhost")
    smtp_port = int(os.getenv("ARGUS_SMTP_PORT", "1025"))

    db = DatabaseEngine(DatabaseSettings(dsn=SecretStr(dsn)))
    transport = SmtpTransport(SmtpSettings(host=smtp_host, port=smtp_port, start_tls=False))
    await db.start()
    try:
        async with db.engine.begin() as conn:
            await conn.run_sync(outbox_events_table.metadata.create_all)

        renderer = TemplateRenderer(
            templates={
                "welcome.subject.j2": "Welcome to Argus Forge, {{ name }}!",
                "welcome.html.j2": "<h1>Hello {{ name }}</h1><p>Your account is ready.</p>",
            }
        )
        rendered = renderer.render("welcome", {"name": "Ada"})
        email = EmailMessageData(
            sender=EmailAddress("noreply@argus-forge.local", "Argus Forge"),
            to=[EmailAddress("ada@example.com", "Ada Lovelace")],
            subject=rendered.subject,
            text_body=rendered.text_body,
            html_body=rendered.html_body,
        )

        sender = MailSender(
            transport,
            suppression_store=InMemorySuppressionStore(),
            rate_limiter=TokenBucketRateLimiter(rate_per_second=10.0, capacity=20.0),
        )
        delivery = MailDeliveryQueue(writer=OutboxWriter(), sender=sender)
        relay = OutboxRelay(db.session_factory)
        delivery.register_with_relay(relay)

        async with session_scope(db.session_factory) as session:
            await delivery.enqueue_email(session, email)

        await relay.process_once()
        print("Signup email delivered via outbox relay.")
    finally:
        await transport.stop()
        await db.stop()


if __name__ == "__main__":
    asyncio.run(main())
