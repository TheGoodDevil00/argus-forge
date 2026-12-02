# Pure SMTP reply-code and enhanced-status-code classifier matching spec/conformance/smtp-classify.vectors.json.
from __future__ import annotations

import re
from dataclasses import dataclass
from enum import StrEnum

_ENHANCED_CODE_RE = re.compile(r"\b([245]\.\d{1,3}\.\d{1,3})\b")

# Enhanced codes that explicitly signal an invalid/disabled/non-existent recipient mailbox.
_SUPPRESS_ENHANCED_CODES = frozenset({"5.1.1", "5.1.2", "5.1.3", "5.1.10", "5.2.1", "5.2.4"})
_SUPPRESS_KEYWORDS = (
    "user unknown",
    "no such user",
    "does not exist",
    "unknown user",
    "mailbox unavailable",
    "recipient not found",
    "account disabled",
    "bad destination",
    "unsubscribe",
    "opted out",
    "opt-out",
    "complaint",
)


class SmtpOutcome(StrEnum):
    RETRY = "RETRY"
    PERMANENT = "PERMANENT"
    SUPPRESS = "SUPPRESS"


@dataclass(frozen=True, slots=True)
class SmtpClassification:
    outcome: SmtpOutcome
    code: int
    enhanced_code: str | None
    reason: str


def extract_enhanced_code(message: str) -> str | None:
    match = _ENHANCED_CODE_RE.search(message)
    return match.group(1) if match else None


def classify_smtp_reply(
    code: int,
    message: str = "",
    *,
    enhanced_code: str | None = None,
) -> SmtpClassification:
    resolved_enhanced = enhanced_code if enhanced_code is not None else extract_enhanced_code(message)
    lowered = message.lower()

    # 4xx SMTP replies (or 4.x.x enhanced codes) are transient deferrals/greylisting/throttles.
    if 400 <= code < 500 or (resolved_enhanced is not None and resolved_enhanced.startswith("4.")):
        return SmtpClassification(
            outcome=SmtpOutcome.RETRY,
            code=code,
            enhanced_code=resolved_enhanced,
            reason="transient_smtp_4xx",
        )

    if 500 <= code < 600:
        if resolved_enhanced in _SUPPRESS_ENHANCED_CODES:
            return SmtpClassification(
                outcome=SmtpOutcome.SUPPRESS,
                code=code,
                enhanced_code=resolved_enhanced,
                reason="hard_bounce_enhanced_code",
            )
        if code in (550, 551, 553) and any(kw in lowered for kw in _SUPPRESS_KEYWORDS):
            return SmtpClassification(
                outcome=SmtpOutcome.SUPPRESS,
                code=code,
                enhanced_code=resolved_enhanced,
                reason="hard_bounce_message",
            )
        return SmtpClassification(
            outcome=SmtpOutcome.PERMANENT,
            code=code,
            enhanced_code=resolved_enhanced,
            reason="permanent_smtp_5xx",
        )

    # Unexpected/negative local transport error codes (e.g., socket drop represented as -1) are retried safely.
    return SmtpClassification(
        outcome=SmtpOutcome.RETRY,
        code=code,
        enhanced_code=resolved_enhanced,
        reason="transport_failure",
    )


__all__ = [
    "SmtpClassification",
    "SmtpOutcome",
    "classify_smtp_reply",
    "extract_enhanced_code",
]
