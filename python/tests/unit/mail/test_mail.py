# Unit tests for argus_forge.mail modules covering bounces, partial refusals, syntax errors, and headers.
from __future__ import annotations

import aiosmtplib
import pytest
from jinja2 import TemplateSyntaxError

from argus_forge.core.errors import ConfigurationError
from argus_forge.mail.classify import SmtpOutcome, classify_smtp_reply
from argus_forge.mail.message import Attachment, EmailAddress, EmailMessageData, build_mime_message
from argus_forge.mail.sender import MailSender
from argus_forge.mail.suppression import InMemorySuppressionStore
from argus_forge.mail.templates import TemplateRenderer
from argus_forge.mail.transport import SmtpSettings, SmtpTransport, SmtpTransportError
from argus_forge.resilience.backoff import FixedBackoff
from argus_forge.resilience.retry import RetryPolicy
from argus_forge.testing.fakes import FakeMailTransport


def test_mime_builder_header_guards() -> None:
    for bad in ("bad\r\n@example.com", "bad\x00@example.com", "bad user@example.com", "<a@b.com>"):
        with pytest.raises(ConfigurationError):
            EmailAddress(bad)

    with pytest.raises(ConfigurationError):
        EmailMessageData(
            sender=EmailAddress("noreply@example.com"),
            to=[EmailAddress("alice@example.com")],
            subject="Hi",
            text_body="Body",
            headers={"Bcc": "evil@example.com"},
        )

    msg_data = EmailMessageData(
        sender=EmailAddress("noreply@example.com", "Argus"),
        to=[EmailAddress("alice@example.com")],
        bcc=[EmailAddress("audit@example.com")],
        subject="Welcome",
        text_body="Hi",
        html_body="<p>Hi</p>",
        attachments=[Attachment(filename="note.txt", content=b"hello", content_type="text/plain")],
    )
    mime = build_mime_message(msg_data)
    assert "Bcc" not in mime
    assert msg_data.all_recipients == ["alice@example.com", "audit@example.com"]


def test_template_renderer_autoescaping_and_syntax_error() -> None:
    renderer = TemplateRenderer(
        templates={
            "signup.subject.j2": "Hello {{ name }}",
            "signup.html.j2": "<p>Welcome <b>{{ name }}</b></p>",
            "broken.subject.j2": "Broken",
            "broken.html.j2": "{% if unclosed %}",
        }
    )
    rendered = renderer.render("signup", {"name": "<script>alert(1)</script>"})
    assert "&lt;script&gt;" in (rendered.html_body or "")
    assert "Welcome" in rendered.text_body

    with pytest.raises(TemplateSyntaxError):
        renderer.render("broken")


async def test_mail_sender_retry_and_auto_suppression() -> None:
    transport = FakeMailTransport()
    suppressions = InMemorySuppressionStore()
    sender = MailSender(
        transport,
        suppression_store=suppressions,
        retry_policy=RetryPolicy(max_attempts=2, backoff=FixedBackoff(0.0)),
    )

    msg = EmailMessageData(
        sender=EmailAddress("noreply@example.com"),
        to=[EmailAddress("user@example.com")],
        subject="Hi",
        text_body="Body",
    )

    transport.fail_next(
        SmtpTransportError("temp", classification=classify_smtp_reply(450, "4.2.1 try later"))
    )
    res = await sender.send(msg)
    assert res.sent is True and len(transport.sent_messages) == 1

    transport.fail_next(
        SmtpTransportError("bounce", classification=classify_smtp_reply(550, "5.1.1 user unknown"))
    )
    with pytest.raises(SmtpTransportError) as exc_info:
        await sender.send(msg)
    assert exc_info.value.classification.outcome == SmtpOutcome.SUPPRESS
    assert await suppressions.is_suppressed("user@example.com") is True

    res2 = await sender.send(msg)
    assert res2.sent is False and res2.suppressed_recipients == ("user@example.com",)


async def test_smtp_transport_handles_recipients_refused_partial_and_value_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeSmtpClient:
        def __init__(self, mode: str) -> None:
            self.is_connected = True
            self.mode = mode
            self.closed = False

        async def noop(self) -> None:
            return None

        async def quit(self) -> None:
            self.closed = True

        def close(self) -> None:
            self.closed = True

        async def send_message(self, *args, **kwargs):  # type: ignore[no-untyped-def]
            if self.mode == "refused":
                err = aiosmtplib.SMTPRecipientRefused(550, "5.1.1 user unknown", "bad@example.com")
                raise aiosmtplib.SMTPRecipientsRefused([err])
            if self.mode == "partial":
                resp = aiosmtplib.SMTPResponse(550, "5.1.1 user unknown")
                return ({"bad@example.com": resp}, "250 OK partial")
            raise ValueError("bad local addr")

    transport = SmtpTransport(SmtpSettings(host="localhost", port=1025, start_tls=False))
    suppressions = InMemorySuppressionStore()
    sender = MailSender(
        transport,
        suppression_store=suppressions,
        retry_policy=RetryPolicy(max_attempts=1, backoff=FixedBackoff(0.0)),
    )

    multi_msg = EmailMessageData(
        sender=EmailAddress("noreply@example.com"),
        to=[EmailAddress("good@example.com"), EmailAddress("bad@example.com")],
        subject="Hi",
        text_body="Body",
    )

    # 1. SMTPRecipientsRefused -> SUPPRESS (non-retryable) and auto-suppresses bad@example.com
    async def _checkout_refused():  # type: ignore[no-untyped-def]
        from argus_forge.mail.transport import _PooledClient

        return _PooledClient(client=FakeSmtpClient("refused"), created_at=0.0)  # type: ignore[arg-type]

    monkeypatch.setattr(transport, "_checkout", _checkout_refused)
    with pytest.raises(SmtpTransportError) as exc1:
        await sender.send(multi_msg)
    assert exc1.value.retryable is False
    assert exc1.value.classification.outcome == SmtpOutcome.SUPPRESS
    assert await suppressions.is_suppressed("bad@example.com") is True
    assert await suppressions.is_suppressed("good@example.com") is False

    # 2. Partial refusal on multi-recipient send_message -> surfaces partial_success + suppresses bounced recipient
    await suppressions.unsuppress("bad@example.com")

    async def _checkout_partial():  # type: ignore[no-untyped-def]
        from argus_forge.mail.transport import _PooledClient

        return _PooledClient(client=FakeSmtpClient("partial"), created_at=0.0)  # type: ignore[arg-type]

    monkeypatch.setattr(transport, "_checkout", _checkout_partial)
    with pytest.raises(SmtpTransportError) as exc2:
        await sender.send(multi_msg)
    assert exc2.value.partial_success is True
    assert await suppressions.is_suppressed("bad@example.com") is True

    # 3. ValueError from aiosmtplib -> mapped cleanly to non-retryable SmtpTransportError
    async def _checkout_valerr():  # type: ignore[no-untyped-def]
        from argus_forge.mail.transport import _PooledClient

        return _PooledClient(client=FakeSmtpClient("valerr"), created_at=0.0)  # type: ignore[arg-type]

    monkeypatch.setattr(transport, "_checkout", _checkout_valerr)
    with pytest.raises(SmtpTransportError) as exc3:
        await transport.send(multi_msg)
    assert exc3.value.retryable is False
    assert exc3.value.classification.outcome == SmtpOutcome.PERMANENT


async def test_smtp_idle_noop_skip_and_attachment_storage_uri_offload() -> None:
    from argus_forge.db.outbox import OutboxEvent, OutboxWriter
    from argus_forge.mail.delivery import MailDeliveryQueue, _serialize_email
    from argus_forge.mail.transport import _PooledClient
    from argus_forge.testing.fakes import FakeClock

    clock = FakeClock(monotonic_start=100.0)
    transport = SmtpTransport(
        SmtpSettings(host="localhost", port=1025, start_tls=False, idle_check_seconds=5.0),
        clock=clock,
    )

    noop_calls = 0

    class CountingSmtpClient:
        is_connected = True

        async def noop(self) -> None:
            nonlocal noop_calls
            noop_calls += 1

        async def quit(self) -> None:
            return None

        def close(self) -> None:
            return None

    pooled = _PooledClient(client=CountingSmtpClient(), created_at=100.0, last_used_at=100.0)  # type: ignore[arg-type]
    transport._release(pooled, healthy=True)

    # Reused within idle_check_seconds -> zero NOOP round-trips.
    clock.advance(2.0)
    checked_out = await transport._checkout()
    assert noop_calls == 0
    transport._release(checked_out, healthy=True)

    # Idle >= 5s -> performs NOOP health check.
    clock.advance(5.0)
    checked_out2 = await transport._checkout()
    assert noop_calls == 1
    transport._release(checked_out2, healthy=False)

    # Attachment storage_uri offload omits content_b64 in outbox JSON and resolves on delivery.
    msg = EmailMessageData(
        sender=EmailAddress("noreply@example.com"),
        to=[EmailAddress("user@example.com")],
        subject="Invoice",
        text_body="See attached",
        attachments=[
            Attachment(
                filename="invoice.pdf",
                content_type="application/pdf",
                storage_uri="s3://my-bucket/invoices/123.pdf",
            )
        ],
    )
    serialized = _serialize_email(msg)
    assert serialized["attachments"][0]["storage_uri"] == "s3://my-bucket/invoices/123.pdf"
    assert "content_b64" not in serialized["attachments"][0]

    fake_transport = FakeMailTransport()
    sender = MailSender(fake_transport)

    async def _resolver(uri: str) -> bytes:
        assert uri == "s3://my-bucket/invoices/123.pdf"
        return b"%PDF-1.4-mock"

    queue = MailDeliveryQueue(
        writer=OutboxWriter(),
        sender=sender,
        attachment_resolver=_resolver,
    )
    res = await queue.handle_outbox_event(
        OutboxEvent(
            id=1, topic="mail.send", payload=serialized, correlation_id="c1", attempts=0, max_attempts=3
        )
    )
    assert res.sent is True
    assert fake_transport.sent_messages[0].attachments[0].content == b"%PDF-1.4-mock"
