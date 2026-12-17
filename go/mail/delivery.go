package mail

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/jackc/pgx/v5"
)

// EmailOutboxTopic is the default transactional outbox topic for queued emails.
const EmailOutboxTopic = "mail.send"

type serializedAddr struct {
	Address     string  `json:"address"`
	DisplayName *string `json:"display_name"`
}

type serializedAttachment struct {
	Filename    string  `json:"filename"`
	ContentB64  string  `json:"content_b64,omitempty"`
	ContentType string  `json:"content_type"`
	Inline      bool    `json:"inline"`
	ContentID   *string `json:"content_id"`
	StorageURI  *string `json:"storage_uri,omitempty"`
}

type serializedEmail struct {
	Sender      serializedAddr         `json:"sender"`
	To          []serializedAddr       `json:"to"`
	Cc          []serializedAddr       `json:"cc"`
	Bcc         []serializedAddr       `json:"bcc"`
	ReplyTo     *serializedAddr        `json:"reply_to"`
	Subject     string                 `json:"subject"`
	TextBody    *string                `json:"text_body"`
	HTMLBody    *string                `json:"html_body"`
	Headers     map[string]string      `json:"headers"`
	Attachments []serializedAttachment `json:"attachments"`
}

func serializeEmail(msg EmailMessageData) serializedEmail {
	conv := func(in []EmailAddress) []serializedAddr {
		out := make([]serializedAddr, len(in))
		for i, a := range in {
			out[i] = serializedAddr{Address: a.Address, DisplayName: a.DisplayName}
		}
		return out
	}
	var replyTo *serializedAddr
	if msg.ReplyTo != nil {
		replyTo = &serializedAddr{Address: msg.ReplyTo.Address, DisplayName: msg.ReplyTo.DisplayName}
	}
	atts := make([]serializedAttachment, len(msg.Attachments))
	for i, a := range msg.Attachments {
		sa := serializedAttachment{
			Filename:    a.Filename,
			ContentType: a.ContentType,
			Inline:      a.Inline,
			ContentID:   a.ContentID,
		}
		if a.StorageURI != nil && *a.StorageURI != "" {
			sa.StorageURI = a.StorageURI
		} else {
			sa.ContentB64 = base64.StdEncoding.EncodeToString(a.Content)
		}
		atts[i] = sa
	}
	headers := msg.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	return serializedEmail{
		Sender:      serializedAddr{Address: msg.Sender.Address, DisplayName: msg.Sender.DisplayName},
		To:          conv(msg.To),
		Cc:          conv(msg.Cc),
		Bcc:         conv(msg.Bcc),
		ReplyTo:     replyTo,
		Subject:     msg.Subject,
		TextBody:    msg.TextBody,
		HTMLBody:    msg.HTMLBody,
		Headers:     headers,
		Attachments: atts,
	}
}

func deserializeEmail(payloadJSON string) (EmailMessageData, error) {
	var raw serializedEmail
	if err := json.Unmarshal([]byte(payloadJSON), &raw); err != nil {
		return EmailMessageData{}, core.ConfigurationError("Invalid serialized email payload", map[string]any{"error": err.Error()})
	}
	toAddrs := func(in []serializedAddr) ([]EmailAddress, error) {
		out := make([]EmailAddress, len(in))
		for i, a := range in {
			addr, err := NewEmailAddress(a.Address, a.DisplayName)
			if err != nil {
				return nil, err
			}
			out[i] = addr
		}
		return out, nil
	}
	sender, err := NewEmailAddress(raw.Sender.Address, raw.Sender.DisplayName)
	if err != nil {
		return EmailMessageData{}, err
	}
	to, err := toAddrs(raw.To)
	if err != nil {
		return EmailMessageData{}, err
	}
	cc, err := toAddrs(raw.Cc)
	if err != nil {
		return EmailMessageData{}, err
	}
	bcc, err := toAddrs(raw.Bcc)
	if err != nil {
		return EmailMessageData{}, err
	}
	var replyTo *EmailAddress
	if raw.ReplyTo != nil {
		rt, err := NewEmailAddress(raw.ReplyTo.Address, raw.ReplyTo.DisplayName)
		if err != nil {
			return EmailMessageData{}, err
		}
		replyTo = &rt
	}
	atts := make([]Attachment, len(raw.Attachments))
	for i, a := range raw.Attachments {
		var content []byte
		if a.ContentB64 != "" {
			var decErr error
			content, decErr = base64.StdEncoding.DecodeString(a.ContentB64)
			if decErr != nil {
				return EmailMessageData{}, core.ConfigurationError("Invalid base64 attachment content", nil)
			}
		}
		atts[i] = Attachment{
			Filename:    a.Filename,
			Content:     content,
			ContentType: a.ContentType,
			Inline:      a.Inline,
			ContentID:   a.ContentID,
			StorageURI:  a.StorageURI,
		}
	}
	return EmailMessageData{
		Sender:      sender,
		To:          to,
		Cc:          cc,
		Bcc:         bcc,
		ReplyTo:     replyTo,
		Subject:     raw.Subject,
		TextBody:    raw.TextBody,
		HTMLBody:    raw.HTMLBody,
		Headers:     raw.Headers,
		Attachments: atts,
	}, nil
}

// MailDeliveryQueue enqueues emails inside caller DB transactions and handles outbox delivery events.
type MailDeliveryQueue struct {
	Writer             *db.OutboxWriter
	Sender             *MailSender
	Topic              string
	AttachmentResolver func(ctx context.Context, uri string) ([]byte, error)
}

// NewMailDeliveryQueue creates a MailDeliveryQueue.
func NewMailDeliveryQueue(writer *db.OutboxWriter, sender *MailSender, topic string) *MailDeliveryQueue {
	if topic == "" {
		topic = EmailOutboxTopic
	}
	return &MailDeliveryQueue{
		Writer: writer,
		Sender: sender,
		Topic:  topic,
	}
}

// EnqueueEmail serializes message into argus_outbox_events inside tx.
func (q *MailDeliveryQueue) EnqueueEmail(
	ctx context.Context,
	tx pgx.Tx,
	message EmailMessageData,
	maxAttempts int,
	availableAt *time.Time,
) (int64, error) {
	if err := message.Validate(); err != nil {
		return 0, err
	}
	return q.Writer.Enqueue(ctx, tx, q.Topic, serializeEmail(message), db.EnqueueOptions{
		MaxAttempts: maxAttempts,
		AvailableAt: availableAt,
	})
}

// HandleOutboxEvent deserializes and delivers one outbox event via MailSender.
func (q *MailDeliveryQueue) HandleOutboxEvent(ctx context.Context, event db.OutboxEvent) (SendResult, error) {
	msg, err := deserializeEmail(event.PayloadJSON)
	if err != nil {
		return SendResult{}, err
	}
	for i := range msg.Attachments {
		att := &msg.Attachments[i]
		if att.StorageURI != nil && *att.StorageURI != "" && len(att.Content) == 0 {
			if q.AttachmentResolver == nil {
				return SendResult{}, core.ConfigurationError("Outbox email attachment uses storage_uri but no AttachmentResolver is configured", nil)
			}
			resolved, resErr := q.AttachmentResolver(ctx, *att.StorageURI)
			if resErr != nil {
				return SendResult{}, resErr
			}
			att.Content = resolved
		}
	}
	return q.Sender.Send(ctx, msg)
}

// RegisterWithRelay registers the mail delivery handler on relay.
func (q *MailDeliveryQueue) RegisterWithRelay(relay *db.OutboxRelay) error {
	return relay.RegisterHandler(q.Topic, func(ctx context.Context, ev db.OutboxEvent) error {
		_, err := q.HandleOutboxEvent(ctx, ev)
		return err
	})
}
