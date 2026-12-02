# Unit tests for argus_forge.mail modules using FakeMailTransport and InMemorySuppressionStore.
from __future__ import annotations

import pytest

from argus_forge.core.errors import ConfigurationError
from argus_forge.mail.classify import SmtpOutcome, classify_smtp_reply
from argus_forge.mail.message import Attachment, EmailAddress, EmailMessageData, build_mime_message
from argus_forge.mail.sender import MailSender
from argus_forge.mail.suppression import InMemorySuppressionStore
from argus_forge.mail.templates import TemplateRenderer
from argus_forge.mail.transport import SmtpTransportError
from argus_forge.resilience.backoff import FixedBackoff
from argus_forge.resilience.retry import RetryPolicy
from argus_forge.testing.fakes import FakeMailTransport


def test_mime_builder_and_header_injection_guard() -> None:
    with pytest.raises(ConfigurationError):
        EmailAddress("bad\r\n@example.com")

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


def test_template_renderer_autoescaping_and_text_fallback() -> None:
    renderer = TemplateRenderer(
        templates={
            "signup.subject.j2": "Hello {{ name }}",
            "signup.html.j2": "<p>Welcome <b>{{ name }}</b></p>",
        }
    )
    rendered = renderer.render("signup", {"name": "<script>alert(1)</script>"})
    assert "&lt;script&gt;" in (rendered.html_body or "")
    assert "Welcome" in rendered.text_body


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

    # 450 transient failure retries and succeeds on 2nd attempt
    transport.fail_next(SmtpTransportError("temp", classification=classify_smtp_reply(450, "4.2.1 try later")))
    res = await sender.send(msg)
    assert res.sent is True and len(transport.sent_messages) == 1

    # 550 5.1.1 hard bounce fails immediately and records suppression
    transport.fail_next(SmtpTransportError("bounce", classification=classify_smtp_reply(550, "5.1.1 user unknown")))
    with pytest.raises(SmtpTransportError) as exc_info:
        await sender.send(msg)
    assert exc_info.value.classification.outcome == SmtpOutcome.SUPPRESS
    assert await suppressions.is_suppressed("user@example.com") is True

    # Subsequent sends skip SMTP cleanly
    res2 = await sender.send(msg)
    assert res2.sent is False and res2.suppressed_recipients == ("user@example.com",)
    assert len(transport.sent_messages) == 1
