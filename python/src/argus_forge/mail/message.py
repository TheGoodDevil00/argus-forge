# MIME email message builder with header-injection defense and HTML/plain-text multipart support.
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from email.message import EmailMessage
from email.utils import formataddr

from argus_forge.core.errors import ConfigurationError

_RESERVED_HEADERS = frozenset({"from", "to", "cc", "bcc", "reply-to", "subject"})


def _reject_crlf(value: str, *, field_name: str) -> str:
    # CR/LF or NUL inside SMTP headers/addresses lets attackers inject arbitrary headers or break aiosmtplib.
    if "\r" in value or "\n" in value or "\x00" in value:
        raise ConfigurationError(
            f"Control characters (CR/LF/NUL) are forbidden in {field_name}",
            details={"field": field_name},
        )
    return value


@dataclass(frozen=True, slots=True)
class EmailAddress:
    address: str
    display_name: str | None = None

    def __post_init__(self) -> None:
        _reject_crlf(self.address, field_name="address")
        # Reject whitespace, angle brackets, or other ASCII control characters that cause aiosmtplib ValueError.
        if (
            not self.address
            or "@" not in self.address
            or "<" in self.address
            or ">" in self.address
            or any(ch.isspace() or ord(ch) < 32 for ch in self.address)
        ):
            raise ConfigurationError("Invalid email address", details={"address": self.address})
        local, domain = self.address.rsplit("@", 1)
        if not local or not domain:
            raise ConfigurationError("Invalid email address", details={"address": self.address})
        if self.display_name is not None:
            _reject_crlf(self.display_name, field_name="display_name")

    def format(self) -> str:
        return formataddr((self.display_name or "", self.address))


@dataclass(frozen=True, slots=True)
class Attachment:
    filename: str
    content: bytes = b""
    content_type: str = "application/octet-stream"
    inline: bool = False
    content_id: str | None = None
    storage_uri: str | None = None

    def __post_init__(self) -> None:
        if not self.filename:
            raise ConfigurationError("Attachment filename must be non-empty")
        _reject_crlf(self.filename, field_name="filename")
        if "/" not in self.content_type:
            raise ConfigurationError("Attachment content_type must be 'maintype/subtype'")
        if self.storage_uri is not None:
            _reject_crlf(self.storage_uri, field_name="storage_uri")
            if not self.storage_uri.strip():
                raise ConfigurationError("Attachment storage_uri must be non-empty when provided")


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

        seen_headers: set[str] = set()
        for header_name, header_value in self.headers.items():
            _reject_crlf(header_name, field_name="header_name")
            _reject_crlf(header_value, field_name="header_value")
            lowered = header_name.strip().lower()
            if not lowered or lowered in _RESERVED_HEADERS:
                raise ConfigurationError(
                    f"Header {header_name!r} is reserved and must be set via message fields",
                    details={"header": header_name},
                )
            if lowered in seen_headers:
                raise ConfigurationError(
                    f"Duplicate header {header_name!r} is not allowed",
                    details={"header": header_name},
                )
            seen_headers.add(lowered)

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
