use std::collections::{BTreeMap, HashSet};

use lettre::message::header::{ContentType, HeaderName, HeaderValue};
use lettre::message::{Attachment as LettreAttachment, Mailbox, MultiPart, SinglePart};
use lettre::{Address, Message};
use serde_json::json;

use crate::core::errors::{ArgusError, ArgusResult};

const RESERVED_HEADERS: &[&str] = &["from", "to", "cc", "bcc", "reply-to", "subject"];

fn reject_crlf(value: &str, field_name: &str) -> ArgusResult<()> {
    if value.contains('\r') || value.contains('\n') || value.contains('\0') {
        return Err(ArgusError::configuration(format!(
            "Control characters (CR/LF/NUL) are forbidden in {field_name}"
        ))
        .with_detail("field", json!(field_name)));
    }
    Ok(())
}

/// Validated email address with optional display name and CR/LF/NUL header-injection defense.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailAddress {
    pub address: String,
    pub display_name: Option<String>,
}

impl EmailAddress {
    pub fn new(address: impl Into<String>, display_name: Option<String>) -> ArgusResult<Self> {
        let addr = address.into();
        reject_crlf(&addr, "address")?;
        if addr.is_empty()
            || !addr.contains('@')
            || addr.contains('<')
            || addr.contains('>')
            || addr
                .chars()
                .any(|ch| ch.is_whitespace() || (ch as u32) < 32)
        {
            return Err(ArgusError::configuration("Invalid email address")
                .with_detail("address", json!(addr)));
        }
        let Some((local, domain)) = addr.rsplit_once('@') else {
            return Err(ArgusError::configuration("Invalid email address")
                .with_detail("address", json!(addr)));
        };
        if local.is_empty() || domain.is_empty() {
            return Err(ArgusError::configuration("Invalid email address")
                .with_detail("address", json!(addr)));
        }
        if let Some(dn) = &display_name {
            reject_crlf(dn, "display_name")?;
        }
        Ok(Self {
            address: addr,
            display_name,
        })
    }

    pub fn to_mailbox(&self) -> ArgusResult<Mailbox> {
        let parsed: Address = self.address.parse().map_err(|e| {
            ArgusError::configuration(format!("Invalid email address {:?}: {e}", self.address))
        })?;
        Ok(Mailbox::new(self.display_name.clone(), parsed))
    }
}

/// Validated MIME attachment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attachment {
    pub filename: String,
    pub content: Vec<u8>,
    pub content_type: String,
    pub inline: bool,
    pub content_id: Option<String>,
    pub storage_uri: Option<String>,
}

impl Attachment {
    pub fn new(
        filename: impl Into<String>,
        content: Vec<u8>,
        content_type: Option<&str>,
        inline: bool,
        content_id: Option<String>,
    ) -> ArgusResult<Self> {
        let fname = filename.into();
        if fname.is_empty() {
            return Err(ArgusError::configuration(
                "Attachment filename must be non-empty",
            ));
        }
        reject_crlf(&fname, "filename")?;
        let ct = content_type
            .unwrap_or("application/octet-stream")
            .to_owned();
        if !ct.contains('/') {
            return Err(ArgusError::configuration(
                "Attachment content_type must be 'maintype/subtype'",
            ));
        }
        Ok(Self {
            filename: fname,
            content,
            content_type: ct,
            inline,
            content_id,
            storage_uri: None,
        })
    }

    pub fn from_storage_uri(
        filename: impl Into<String>,
        storage_uri: impl Into<String>,
        content_type: Option<&str>,
        inline: bool,
        content_id: Option<String>,
    ) -> ArgusResult<Self> {
        let uri = storage_uri.into();
        reject_crlf(&uri, "storage_uri")?;
        if uri.trim().is_empty() {
            return Err(ArgusError::configuration(
                "Attachment storage_uri must be non-empty when provided",
            ));
        }
        let mut att = Self::new(filename, Vec::new(), content_type, inline, content_id)?;
        att.storage_uri = Some(uri);
        Ok(att)
    }
}

/// Validated email payload before MIME serialization.
#[derive(Debug, Clone)]
pub struct EmailMessageData {
    pub sender: EmailAddress,
    pub to: Vec<EmailAddress>,
    pub subject: String,
    pub text_body: Option<String>,
    pub html_body: Option<String>,
    pub cc: Vec<EmailAddress>,
    pub bcc: Vec<EmailAddress>,
    pub reply_to: Option<EmailAddress>,
    pub headers: BTreeMap<String, String>,
    pub attachments: Vec<Attachment>,
}

impl EmailMessageData {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        sender: EmailAddress,
        to: Vec<EmailAddress>,
        subject: impl Into<String>,
        text_body: Option<String>,
        html_body: Option<String>,
        cc: Vec<EmailAddress>,
        bcc: Vec<EmailAddress>,
        reply_to: Option<EmailAddress>,
        headers: BTreeMap<String, String>,
        attachments: Vec<Attachment>,
    ) -> ArgusResult<Self> {
        let subj = subject.into();
        let data = Self {
            sender,
            to,
            subject: subj,
            text_body,
            html_body,
            cc,
            bcc,
            reply_to,
            headers,
            attachments,
        };
        data.validate()?;
        Ok(data)
    }

    pub fn validate(&self) -> ArgusResult<()> {
        if self.to.is_empty() {
            return Err(ArgusError::configuration(
                "Email must have at least one recipient in 'to'",
            ));
        }
        reject_crlf(&self.subject, "subject")?;
        if self.text_body.is_none() && self.html_body.is_none() {
            return Err(ArgusError::configuration(
                "Email must provide at least one of text_body or html_body",
            ));
        }

        let mut seen = HashSet::new();
        for (h_name, h_val) in &self.headers {
            reject_crlf(h_name, "header_name")?;
            reject_crlf(h_val, "header_value")?;
            let lowered = h_name.trim().to_ascii_lowercase();
            if lowered.is_empty() || RESERVED_HEADERS.contains(&lowered.as_str()) {
                return Err(ArgusError::configuration(format!(
                    "Header {h_name:?} is reserved and must be set via message fields"
                ))
                .with_detail("header", json!(h_name)));
            }
            if !seen.insert(lowered) {
                return Err(ArgusError::configuration(format!(
                    "Duplicate header {h_name:?} is not allowed"
                ))
                .with_detail("header", json!(h_name)));
            }
        }
        Ok(())
    }

    /// Returns all envelope recipients (`to` + `cc` + `bcc`) for SMTP `RCPT TO` without exposing `bcc` in headers.
    #[must_use]
    pub fn all_recipients(&self) -> Vec<String> {
        self.to
            .iter()
            .chain(self.cc.iter())
            .chain(self.bcc.iter())
            .map(|a| a.address.clone())
            .collect()
    }
}

/// Builds a header-safe RFC-5322 [`lettre::Message`] (omitting `Bcc` headers while keeping `Bcc` in `envelope()`).
pub fn build_mime_message(data: &EmailMessageData) -> ArgusResult<Message> {
    data.validate()?;

    let mut builder = Message::builder()
        .from(data.sender.to_mailbox()?)
        .subject(&data.subject);

    for addr in &data.to {
        builder = builder.to(addr.to_mailbox()?);
    }
    for addr in &data.cc {
        builder = builder.cc(addr.to_mailbox()?);
    }
    if let Some(rt) = &data.reply_to {
        builder = builder.reply_to(rt.to_mailbox()?);
    }
    for (k, v) in &data.headers {
        let h_name = HeaderName::new_from_ascii(k.clone()).map_err(|e| {
            ArgusError::configuration(format!("Invalid custom header name {k:?}: {e}"))
        })?;
        builder = builder.raw_header(HeaderValue::new(h_name, v.clone()));
    }

    let body_part: MultiPart = match (&data.text_body, &data.html_body) {
        (Some(txt), Some(html)) => MultiPart::alternative_plain_html(txt.clone(), html.clone()),
        (None, Some(html)) => MultiPart::alternative().singlepart(SinglePart::html(html.clone())),
        (Some(txt), None) => MultiPart::alternative().singlepart(SinglePart::plain(txt.clone())),
        (None, None) => {
            return Err(ArgusError::configuration(
                "Email must provide at least one of text_body or html_body",
            ));
        }
    };

    let msg = if data.attachments.is_empty() && data.text_body.is_some() && data.html_body.is_none()
    {
        builder
            .header(ContentType::TEXT_PLAIN)
            .body(data.text_body.clone().expect("checked"))
            .map_err(|e| ArgusError::configuration(format!("Failed to build email: {e}")))?
    } else if data.attachments.is_empty() && data.html_body.is_some() && data.text_body.is_none() {
        builder
            .header(ContentType::TEXT_HTML)
            .body(data.html_body.clone().expect("checked"))
            .map_err(|e| ArgusError::configuration(format!("Failed to build email: {e}")))?
    } else if data.attachments.is_empty() {
        builder.multipart(body_part).map_err(|e| {
            ArgusError::configuration(format!("Failed to build multipart email: {e}"))
        })?
    } else {
        let mut mixed = MultiPart::mixed().multipart(body_part);
        for att in &data.attachments {
            let ct = ContentType::parse(&att.content_type).map_err(|e| {
                ArgusError::configuration(format!(
                    "Invalid attachment content_type {:?}: {e}",
                    att.content_type
                ))
            })?;
            let part = if att.inline {
                let cid = att
                    .content_id
                    .as_deref()
                    .map(|c| c.trim_matches(['<', '>']).to_owned())
                    .unwrap_or_else(|| att.filename.clone());
                LettreAttachment::new_inline(cid).body(att.content.clone(), ct)
            } else {
                LettreAttachment::new(att.filename.clone()).body(att.content.clone(), ct)
            };
            mixed = mixed.singlepart(part);
        }
        builder
            .multipart(mixed)
            .map_err(|e| ArgusError::configuration(format!("Failed to build email: {e}")))?
    };

    Ok(msg)
}

/// Builds raw RFC-5322 MIME bytes for diagnostics and unit inspection.
pub fn build_mime_bytes(data: &EmailMessageData) -> ArgusResult<Vec<u8>> {
    Ok(build_mime_message(data)?.formatted())
}
