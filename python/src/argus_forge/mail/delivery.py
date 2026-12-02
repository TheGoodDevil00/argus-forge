# Durable DB-backed email delivery queue built on top of db/outbox.py.
from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from argus_forge.db.outbox import OutboxEvent, OutboxRelay, OutboxWriter

from .message import Attachment, EmailAddress, EmailMessageData
from .sender import MailSender, SendResult

EMAIL_OUTBOX_TOPIC = "mail.send"


def _serialize_email(message: EmailMessageData) -> dict[str, Any]:
    return {
        "sender": {"address": message.sender.address, "display_name": message.sender.display_name},
        "to": [{"address": a.address, "display_name": a.display_name} for a in message.to],
        "cc": [{"address": a.address, "display_name": a.display_name} for a in message.cc],
        "bcc": [{"address": a.address, "display_name": a.display_name} for a in message.bcc],
        "reply_to": (
            {"address": message.reply_to.address, "display_name": message.reply_to.display_name}
            if message.reply_to is not None
            else None
        ),
        "subject": message.subject,
        "text_body": message.text_body,
        "html_body": message.html_body,
        "headers": dict(message.headers),
        "attachments": [
            {
                "filename": att.filename,
                "content_b64": base64.b64encode(att.content).decode("ascii"),
                "content_type": att.content_type,
                "inline": att.inline,
                "content_id": att.content_id,
            }
            for att in message.attachments
        ],
    }


def _deserialize_email(payload: dict[str, Any]) -> EmailMessageData:
    def _addr(raw: dict[str, Any]) -> EmailAddress:
        return EmailAddress(address=str(raw["address"]), display_name=raw.get("display_name"))

    reply_to_raw = payload.get("reply_to")
    return EmailMessageData(
        sender=_addr(payload["sender"]),
        to=[_addr(item) for item in payload["to"]],
        cc=[_addr(item) for item in payload.get("cc", ())],
        bcc=[_addr(item) for item in payload.get("bcc", ())],
        reply_to=_addr(reply_to_raw) if reply_to_raw is not None else None,
        subject=str(payload["subject"]),
        text_body=payload.get("text_body"),
        html_body=payload.get("html_body"),
        headers=dict(payload.get("headers", {})),
        attachments=[
            Attachment(
                filename=str(att["filename"]),
                content=base64.b64decode(att["content_b64"]),
                content_type=str(att["content_type"]),
                inline=bool(att.get("inline", False)),
                content_id=att.get("content_id"),
            )
            for att in payload.get("attachments", ())
        ],
    )


@dataclass(slots=True)
class MailDeliveryQueue:
    writer: OutboxWriter
    sender: MailSender
    topic: str = EMAIL_OUTBOX_TOPIC

    async def enqueue_email(
        self,
        session: AsyncSession,
        message: EmailMessageData,
        *,
        max_attempts: int = 5,
        available_at: datetime | None = None,
    ) -> int:
        # Enqueues inside the caller's active DB transaction so email is sent iff the business write commits.
        return await self.writer.enqueue(
            session,
            topic=self.topic,
            payload=_serialize_email(message),
            max_attempts=max_attempts,
            available_at=available_at,
        )

    async def handle_outbox_event(self, event: OutboxEvent) -> SendResult:
        message = _deserialize_email(event.payload)
        return await self.sender.send(message)

    def register_with_relay(self, relay: OutboxRelay) -> None:
        async def _dispatch(event: OutboxEvent) -> None:
            await self.handle_outbox_event(event)

        relay.register_handler(self.topic, _dispatch)


__all__ = [
    "EMAIL_OUTBOX_TOPIC",
    "MailDeliveryQueue",
]
