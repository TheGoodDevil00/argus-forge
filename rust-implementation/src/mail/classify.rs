use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

static ENHANCED_CODE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b([245]\.\d{1,3}\.\d{1,3})\b").expect("valid regex"));

const SUPPRESS_ENHANCED_CODES: &[&str] = &["5.1.1", "5.1.2", "5.1.3", "5.1.10", "5.2.1", "5.2.4"];

const SUPPRESS_KEYWORDS: &[&str] = &[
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
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SmtpOutcome {
    Retry,
    Permanent,
    Suppress,
}

impl SmtpOutcome {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retry => "RETRY",
            Self::Permanent => "PERMANENT",
            Self::Suppress => "SUPPRESS",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpClassification {
    pub outcome: SmtpOutcome,
    pub code: i32,
    pub enhanced_code: Option<String>,
    pub reason: &'static str,
}

#[must_use]
pub fn extract_enhanced_code(message: &str) -> Option<String> {
    ENHANCED_CODE_RE
        .captures(message)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
}

/// Classifies an SMTP `(reply_code, message, enhanced_code)` into `RETRY`, `SUPPRESS`, or `PERMANENT`
/// matching `spec/components/smtp-delivery.md` and `spec/conformance/smtp-classify.vectors.json`.
#[must_use]
pub fn classify_smtp_reply(
    code: i32,
    message: &str,
    enhanced_code: Option<&str>,
) -> SmtpClassification {
    let resolved_enhanced = enhanced_code
        .map(str::to_owned)
        .or_else(|| extract_enhanced_code(message));
    let lowered = message.to_ascii_lowercase();

    if (400..500).contains(&code)
        || resolved_enhanced
            .as_deref()
            .is_some_and(|e| e.starts_with("4."))
    {
        return SmtpClassification {
            outcome: SmtpOutcome::Retry,
            code,
            enhanced_code: resolved_enhanced,
            reason: "transient_smtp_4xx",
        };
    }

    if (500..600).contains(&code) {
        if let Some(enh) = resolved_enhanced.as_deref()
            && SUPPRESS_ENHANCED_CODES.contains(&enh)
        {
            return SmtpClassification {
                outcome: SmtpOutcome::Suppress,
                code,
                enhanced_code: resolved_enhanced,
                reason: "hard_bounce_enhanced_code",
            };
        }
        if matches!(code, 550 | 551 | 553)
            && SUPPRESS_KEYWORDS.iter().any(|kw| lowered.contains(kw))
        {
            return SmtpClassification {
                outcome: SmtpOutcome::Suppress,
                code,
                enhanced_code: resolved_enhanced,
                reason: "hard_bounce_message",
            };
        }
        return SmtpClassification {
            outcome: SmtpOutcome::Permanent,
            code,
            enhanced_code: resolved_enhanced,
            reason: "permanent_smtp_5xx",
        };
    }

    SmtpClassification {
        outcome: SmtpOutcome::Retry,
        code,
        enhanced_code: resolved_enhanced,
        reason: "transport_failure",
    }
}
