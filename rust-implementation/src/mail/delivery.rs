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
    content_b64: String,
    content_type: String,
    inline: bool,
    content_id: Option<String>,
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
            .map(|att| WireAttachment {
                filename: att.filename.clone(),
                content_b64: STANDARD.encode(&att.content),
                content_type: att.content_type.clone(),
                inline: att.inline,
                content_id: att.content_id.clone(),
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
        let bytes = STANDARD
            .decode(att.content_b64.as_bytes())
            .map_err(|e| ArgusError::configuration(format!("Invalid attachment base64: {e}")))?;
        attachments.push(Attachment::new(
            att.filename,
            bytes,
            Some(&att.content_type),
            att.inline,
            att.content_id,
        )?);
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
}

impl MailDeliveryQueue {
    #[must_use]
    pub fn new(writer: Arc<OutboxWriter>, sender: Arc<MailSender>, topic: Option<&str>) -> Self {
        Self {
            writer,
            sender,
            topic: topic.unwrap_or(EMAIL_OUTBOX_TOPIC).to_owned(),
        }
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
        let msg = deserialize_email(&event.payload)?;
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
