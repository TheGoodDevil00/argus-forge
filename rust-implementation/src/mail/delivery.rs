use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::core::errors::{ArgusError, ArgusResult};
use crate::db::{DbTx, OutboxEvent, OutboxHandler, OutboxRelay, OutboxWriter};

use super::message::{Attachment, EmailAddress, EmailMessageData};
use super::sender::{MailSender, SendResult};

pub const EMAIL_OUTBOX_TOPIC: &str = "mail.send";

#[derive(Serialize, Deserialize)]
struct WireEmailAddress {
    address: String,
    display_name: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct WireAttachment {
    filename: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_b64: Option<String>,
    content_type: String,
    inline: bool,
    content_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage_uri: Option<String>,
}

/// Async resolver for offloaded email attachments referenced by `storage_uri`.
#[async_trait]
pub trait AttachmentResolver: Send + Sync {
    async fn resolve(&self, uri: &str) -> ArgusResult<Vec<u8>>;
}

#[derive(Serialize, Deserialize)]
struct WireEmailPayload {
    sender: WireEmailAddress,
    to: Vec<WireEmailAddress>,
    cc: Vec<WireEmailAddress>,
    bcc: Vec<WireEmailAddress>,
    reply_to: Option<WireEmailAddress>,
    subject: String,
    text_body: Option<String>,
    html_body: Option<String>,
    headers: BTreeMap<String, String>,
    attachments: Vec<WireAttachment>,
}

fn serialize_email(msg: &EmailMessageData) -> ArgusResult<Value> {
    let to_wire = |a: &EmailAddress| WireEmailAddress {
        address: a.address.clone(),
        display_name: a.display_name.clone(),
    };
    let wire = WireEmailPayload {
        sender: to_wire(&msg.sender),
        to: msg.to.iter().map(to_wire).collect(),
        cc: msg.cc.iter().map(to_wire).collect(),
        bcc: msg.bcc.iter().map(to_wire).collect(),
        reply_to: msg.reply_to.as_ref().map(to_wire),
        subject: msg.subject.clone(),
        text_body: msg.text_body.clone(),
        html_body: msg.html_body.clone(),
        headers: msg.headers.clone(),
        attachments: msg
            .attachments
            .iter()
            .map(|att| {
                let (content_b64, storage_uri) = if let Some(uri) = &att.storage_uri {
                    (None, Some(uri.clone()))
                } else {
                    (Some(STANDARD.encode(&att.content)), None)
                };
                WireAttachment {
                    filename: att.filename.clone(),
                    content_b64,
                    content_type: att.content_type.clone(),
                    inline: att.inline,
                    content_id: att.content_id.clone(),
                    storage_uri,
                }
            })
            .collect(),
    };
    serde_json::to_value(wire)
        .map_err(|e| ArgusError::configuration(format!("Failed to serialize outbox email: {e}")))
}

fn deserialize_email(payload: &Value) -> ArgusResult<EmailMessageData> {
    let wire: WireEmailPayload = serde_json::from_value(payload.clone()).map_err(|e| {
        ArgusError::configuration(format!("Failed to deserialize outbox email: {e}"))
    })?;
    let from_wire = |w: WireEmailAddress| EmailAddress::new(w.address, w.display_name);
    let mut attachments = Vec::with_capacity(wire.attachments.len());
    for att in wire.attachments {
        if let Some(uri) = att.storage_uri {
            attachments.push(Attachment::from_storage_uri(
                att.filename,
                uri,
                Some(&att.content_type),
                att.inline,
                att.content_id,
            )?);
        } else {
            let bytes = match att.content_b64 {
                Some(b64) => STANDARD
                    .decode(b64.as_bytes())
                    .map_err(|e| ArgusError::configuration(format!("Invalid attachment base64: {e}")))?,
                None => Vec::new(),
            };
            attachments.push(Attachment::new(
                att.filename,
                bytes,
                Some(&att.content_type),
                att.inline,
                att.content_id,
            )?);
        }
    }
    EmailMessageData::new(
        from_wire(wire.sender)?,
        wire.to
            .into_iter()
            .map(from_wire)
            .collect::<ArgusResult<Vec<_>>>()?,
        wire.subject,
        wire.text_body,
        wire.html_body,
        wire.cc
            .into_iter()
            .map(from_wire)
            .collect::<ArgusResult<Vec<_>>>()?,
        wire.bcc
            .into_iter()
            .map(from_wire)
            .collect::<ArgusResult<Vec<_>>>()?,
        wire.reply_to.map(from_wire).transpose()?,
        wire.headers,
        attachments,
    )
}

/// Durable PostgreSQL-outbox email delivery queue built on top of [`OutboxWriter`] and [`OutboxRelay`].
pub struct MailDeliveryQueue {
    pub writer: Arc<OutboxWriter>,
    pub sender: Arc<MailSender>,
    pub topic: String,
    pub attachment_resolver: Option<Arc<dyn AttachmentResolver>>,
}

impl MailDeliveryQueue {
    #[must_use]
    pub fn new(writer: Arc<OutboxWriter>, sender: Arc<MailSender>, topic: Option<&str>) -> Self {
        Self {
            writer,
            sender,
            topic: topic.unwrap_or(EMAIL_OUTBOX_TOPIC).to_owned(),
            attachment_resolver: None,
        }
    }

    #[must_use]
    pub fn with_attachment_resolver(mut self, resolver: Arc<dyn AttachmentResolver>) -> Self {
        self.attachment_resolver = Some(resolver);
        self
    }

    pub async fn enqueue_email(
        &self,
        tx: &DbTx<'_>,
        message: &EmailMessageData,
        max_attempts: i32,
        available_at: Option<DateTime<Utc>>,
    ) -> ArgusResult<i64> {
        let payload = serialize_email(message)?;
        self.writer
            .enqueue(tx, &self.topic, &payload, max_attempts, available_at, None)
            .await
    }

    pub async fn handle_outbox_event(&self, event: &OutboxEvent) -> ArgusResult<SendResult> {
        let mut msg = deserialize_email(&event.payload)?;
        for att in &mut msg.attachments {
            if let Some(uri) = &att.storage_uri
                && att.content.is_empty()
            {
                let resolver = self.attachment_resolver.as_ref().ok_or_else(|| {
                    ArgusError::configuration(
                        "Outbox email attachment uses storage_uri but no attachment_resolver is configured",
                    )
                })?;
                att.content = resolver.resolve(uri).await?;
            }
        }
        self.sender.send(&msg, None).await
    }

    pub fn register_with_relay(self: &Arc<Self>, relay: &OutboxRelay) -> ArgusResult<()> {
        let queue = Arc::clone(self);
        relay.register_handler(self.topic.clone(), Arc::new(QueueRelayHandler { queue }))
    }
}

struct QueueRelayHandler {
    queue: Arc<MailDeliveryQueue>,
}

#[async_trait]
impl OutboxHandler for QueueRelayHandler {
    async fn handle(&self, event: OutboxEvent) -> ArgusResult<()> {
        self.queue.handle_outbox_event(&event).await.map(|_| ())
    }
}
