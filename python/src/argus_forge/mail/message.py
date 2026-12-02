# MIME email message builder with header-injection defense and HTML/plain-text multipart support.
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from email.message import EmailMessage
from email.utils import formataddr

from argus_forge.core.errors import ConfigurationError


def _reject_crlf(value: str, *, field_name: str) -> str:
    # CR/LF characters inside SMTP headers or addresses allow attackers to inject arbitrary Bcc/Subject headers.
    if "\r" in value or "\n" in value:
        raise ConfigurationError(
            f"Header injection characters (CR/LF) are forbidden in {field_name}",
            details={"field": field_name},
        )
    return value


@dataclass(frozen=True, slots=True)
class EmailAddress:
    address: str
    display_name: str | None = None

    def __post_init__(self) -> None:
        if not self.address or "@" not in self.address:
            raise ConfigurationError("Invalid email address", details={"address": self.address})
        _reject_crlf(self.address, field_name="address")
        if self.display_name is not None:
            _reject_crlf(self.display_name, field_name="display_name")

    def format(self) -> str:
        return formataddr((self.display_name or "", self.address))


@dataclass(frozen=True, slots=True)
class Attachment:
    filename: str
    content: bytes
    content_type: str = "application/octet-stream"
    inline: bool = False
    content_id: str | None = None

    def __post_init__(self) -> None:
        if not self.filename:
            raise ConfigurationError("Attachment filename must be non-empty")
        _reject_crlf(self.filename, field_name="filename")
        if "/" not in self.content_type:
            raise ConfigurationError("Attachment content_type must be 'maintype/subtype'")


@dataclass(frozen=True, slots=True)
class EmailMessageData:
    sender: EmailAddress
    to: Sequence[EmailAddress]
    subject: str
    text_body: str | None = None
    html_body: str | None = None
    cc: Sequence[EmailAddress] = ()
    bcc: Sequence[EmailAddress] = ()
    reply_to: EmailAddress | None = None
    headers: Mapping[str, str] = field(default_factory=dict)
    attachments: Sequence[Attachment] = ()

    def __post_init__(self) -> None:
        if not self.to:
            raise ConfigurationError("Email must have at least one recipient in 'to'")
        _reject_crlf(self.subject, field_name="subject")
        if self.text_body is None and self.html_body is None:
            raise ConfigurationError("Email must provide at least one of text_body or html_body")
        for header_name, header_value in self.headers.items():
            _reject_crlf(header_name, field_name="header_name")
            _reject_crlf(header_value, field_name="header_value")

    @property
    def all_recipients(self) -> list[str]:
        # Preserves Bcc addresses for the SMTP RCPT TO envelope without exposing them in message headers.
        return [addr.address for addr in (*self.to, *self.cc, *self.bcc)]


def build_mime_message(data: EmailMessageData) -> EmailMessage:
    msg = EmailMessage()
    msg["From"] = data.sender.format()
    msg["To"] = ", ".join(addr.format() for addr in data.to)
    if data.cc:
        msg["Cc"] = ", ".join(addr.format() for addr in data.cc)
    if data.reply_to is not None:
        msg["Reply-To"] = data.reply_to.format()
    msg["Subject"] = data.subject
    # Intentionally omit Bcc from MIME headers so recipients cannot see hidden addresses.
    for key, value in data.headers.items():
        msg[key] = value

    if data.text_body is not None and data.html_body is not None:
        msg.set_content(data.text_body, subtype="plain", charset="utf-8")
        msg.add_alternative(data.html_body, subtype="html", charset="utf-8")
    elif data.html_body is not None:
        msg.set_content(data.html_body, subtype="html", charset="utf-8")
    else:
        assert data.text_body is not None
        msg.set_content(data.text_body, subtype="plain", charset="utf-8")

    for attachment in data.attachments:
        maintype, subtype = attachment.content_type.split("/", 1)
        disposition = "inline" if attachment.inline else "attachment"
        cid = f"<{attachment.content_id.strip('<>')}>" if attachment.content_id else None
        msg.add_attachment(
            attachment.content,
            maintype=maintype,
            subtype=subtype,
            filename=attachment.filename,
            disposition=disposition,
            cid=cid,
        )

    return msg


__all__ = [
    "Attachment",
    "EmailAddress",
    "EmailMessageData",
    "build_mime_message",
]
