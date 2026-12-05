pub mod classify;
pub mod delivery;
pub mod message;
pub mod sender;
pub mod suppression;
pub mod templates;
pub mod transport;

pub use classify::{SmtpClassification, SmtpOutcome, classify_smtp_reply, extract_enhanced_code};
pub use delivery::{AttachmentResolver, EMAIL_OUTBOX_TOPIC, MailDeliveryQueue};
pub use message::{
    Attachment, EmailAddress, EmailMessageData, build_mime_bytes, build_mime_message,
};
pub use sender::{MailSender, SendResult};
pub use suppression::{
    InMemorySuppressionStore, PostgresSuppressionStore, SuppressionEntry, SuppressionReason,
    SuppressionStore, normalize_email,
};
pub use templates::{RenderedEmail, TemplateRenderer, html_to_plain_text};
pub use transport::{MailTransport, SmtpSettings, SmtpTransport};
