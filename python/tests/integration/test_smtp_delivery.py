# Integration test: sends email through Mailpit SMTP sink from deploy/docker-compose.yml.
from __future__ import annotations

import os

import pytest

from argus_forge.mail.sender import MailSender
from argus_forge.mail.transport import SmtpSettings, SmtpTransport
from argus_forge.testing.factories import make_test_email

pytestmark = pytest.mark.integration


async def test_smtp_delivery_against_sink(smtp_test_endpoint: tuple[str, int]) -> None:
    if os.getenv("ARGUS_RUN_INTEGRATION") != "1":
        pytest.skip("Set ARGUS_RUN_INTEGRATION=1 with Mailpit running via deploy/docker-compose.yml")

    host, port = smtp_test_endpoint
    transport = SmtpTransport(SmtpSettings(host=host, port=port, start_tls=False))
    await transport.start()
    try:
        sender = MailSender(transport)
        result = await sender.send(make_test_email(subject="Argus Forge Integration"))
        assert result.sent is True
        assert result.message_id is not None
    finally:
        await transport.stop()
