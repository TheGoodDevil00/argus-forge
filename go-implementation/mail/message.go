package mail

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	stdmail "net/mail"
	"net/textproto"
	"sort"
	"strings"
	"unicode"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

var reservedHeaders = map[string]bool{
	"from":     true,
	"to":       true,
	"cc":       true,
	"bcc":      true,
	"reply-to": true,
	"subject":  true,
}

func rejectCRLF(value, fieldName string) error {
	if strings.ContainsAny(value, "\r\n\x00") {
		return core.ConfigurationError(
			fmt.Sprintf("Control characters (CR/LF/NUL) are forbidden in %s", fieldName),
			map[string]any{"field": fieldName},
		)
	}
	return nil
}

// EmailAddress represents a validated email address with optional display name.
type EmailAddress struct {
	Address     string
	DisplayName *string
}

// NewEmailAddress validates and constructs an EmailAddress.
func NewEmailAddress(address string, displayName *string) (EmailAddress, error) {
	if err := rejectCRLF(address, "address"); err != nil {
		return EmailAddress{}, err
	}
	if address == "" || !strings.Contains(address, "@") || strings.ContainsAny(address, "<>") {
		return EmailAddress{}, core.ConfigurationError("Invalid email address", map[string]any{"address": address})
	}
	for _, r := range address {
		if unicode.IsSpace(r) || r < 32 {
			return EmailAddress{}, core.ConfigurationError("Invalid email address", map[string]any{"address": address})
		}
	}
	idx := strings.LastIndex(address, "@")
	if idx <= 0 || idx >= len(address)-1 {
		return EmailAddress{}, core.ConfigurationError("Invalid email address", map[string]any{"address": address})
	}
	if displayName != nil {
		if err := rejectCRLF(*displayName, "display_name"); err != nil {
			return EmailAddress{}, err
		}
	}
	return EmailAddress{Address: address, DisplayName: displayName}, nil
}

// Format formats the address in RFC 5322 form.
func (a EmailAddress) Format() string {
	name := ""
	if a.DisplayName != nil {
		name = *a.DisplayName
	}
	addr := stdmail.Address{Name: name, Address: a.Address}
	return addr.String()
}

// Attachment represents a MIME attachment or inline CID resource.
type Attachment struct {
	Filename    string
	Content     []byte
	ContentType string
	Inline      bool
	ContentID   *string
	StorageURI  *string
}

// Validate checks Attachment invariants.
func (a *Attachment) Validate() error {
	if a.Filename == "" {
		return core.ConfigurationError("Attachment filename must be non-empty", nil)
	}
	if err := rejectCRLF(a.Filename, "filename"); err != nil {
		return err
	}
	if a.ContentType == "" {
		a.ContentType = "application/octet-stream"
	}
	if !strings.Contains(a.ContentType, "/") {
		return core.ConfigurationError("Attachment content_type must be 'maintype/subtype'", nil)
	}
	if a.StorageURI != nil {
		if err := rejectCRLF(*a.StorageURI, "storage_uri"); err != nil {
			return err
		}
		if strings.TrimSpace(*a.StorageURI) == "" {
			return core.ConfigurationError("Attachment storage_uri must be non-empty when provided", nil)
		}
	}
	return nil
}

// EmailMessageData holds validated email fields, headers, bodies, and attachments.
type EmailMessageData struct {
	Sender      EmailAddress
	To          []EmailAddress
	Subject     string
	TextBody    *string
	HTMLBody    *string
	Cc          []EmailAddress
	Bcc         []EmailAddress
	ReplyTo     *EmailAddress
	Headers     map[string]string
	Attachments []Attachment
}

// Validate checks all header-injection and structural invariants on EmailMessageData.
func (m *EmailMessageData) Validate() error {
	if len(m.To) == 0 {
		return core.ConfigurationError("Email must have at least one recipient in 'to'", nil)
	}
	if err := rejectCRLF(m.Subject, "subject"); err != nil {
		return err
	}
	if m.TextBody == nil && m.HTMLBody == nil {
		return core.ConfigurationError("Email must provide at least one of text_body or html_body", nil)
	}
	seen := make(map[string]bool, len(m.Headers))
	for k, v := range m.Headers {
		if err := rejectCRLF(k, "header_name"); err != nil {
			return err
		}
		if err := rejectCRLF(v, "header_value"); err != nil {
			return err
		}
		lowered := strings.ToLower(strings.TrimSpace(k))
		if lowered == "" || reservedHeaders[lowered] {
			return core.ConfigurationError(
				fmt.Sprintf("Header %q is reserved and must be set via message fields", k),
				map[string]any{"header": k},
			)
		}
		if seen[lowered] {
			return core.ConfigurationError(
				fmt.Sprintf("Duplicate header %q is not allowed", k),
				map[string]any{"header": k},
			)
		}
		seen[lowered] = true
	}
	for i := range m.Attachments {
		if err := m.Attachments[i].Validate(); err != nil {
			return err
		}
	}
	return nil
}

// AllRecipients returns To + Cc + Bcc addresses for the SMTP RCPT TO envelope.
func (m *EmailMessageData) AllRecipients() []string {
	out := make([]string, 0, len(m.To)+len(m.Cc)+len(m.Bcc))
	for _, a := range m.To {
		out = append(out, a.Address)
	}
	for _, a := range m.Cc {
		out = append(out, a.Address)
	}
	for _, a := range m.Bcc {
		out = append(out, a.Address)
	}
	return out
}

func formatAddressList(addrs []EmailAddress) string {
	parts := make([]string, len(addrs))
	for i, a := range addrs {
		parts[i] = a.Format()
	}
	return strings.Join(parts, ", ")
}

func writeQPPart(w *multipart.Writer, contentType, body string) error {
	h := make(textproto.MIMEHeader)
	h.Set("Content-Type", contentType)
	h.Set("Content-Transfer-Encoding", "quoted-printable")
	pw, err := w.CreatePart(h)
	if err != nil {
		return err
	}
	qp := quotedprintable.NewWriter(pw)
	if _, err := qp.Write([]byte(body)); err != nil {
		return err
	}
	return qp.Close()
}

// BuildMimeMessage constructs a CRLF-delimited RFC 5322 / MIME email message (omitting Bcc headers).
func BuildMimeMessage(data EmailMessageData) ([]byte, error) {
	var buf bytes.Buffer
	if err := BuildMimeMessageTo(&buf, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// BuildMimeMessageTo writes a CRLF-delimited RFC 5322 / MIME email message into buf.
func BuildMimeMessageTo(buf *bytes.Buffer, data EmailMessageData) error {
	if err := data.Validate(); err != nil {
		return err
	}

	writeHeader := func(name, val string) {
		fmt.Fprintf(buf, "%s: %s\r\n", name, val)
	}

	writeHeader("From", data.Sender.Format())
	writeHeader("To", formatAddressList(data.To))
	if len(data.Cc) > 0 {
		writeHeader("Cc", formatAddressList(data.Cc))
	}
	if data.ReplyTo != nil {
		writeHeader("Reply-To", data.ReplyTo.Format())
	}
	writeHeader("Subject", mime.QEncoding.Encode("utf-8", data.Subject))
	writeHeader("MIME-Version", "1.0")

	if len(data.Headers) > 0 {
		keys := make([]string, 0, len(data.Headers))
		for k := range data.Headers {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			writeHeader(k, data.Headers[k])
		}
	}

	hasAttachments := len(data.Attachments) > 0
	hasBothBodies := data.TextBody != nil && data.HTMLBody != nil

	if !hasAttachments && !hasBothBodies {
		if data.HTMLBody != nil {
			writeHeader("Content-Type", "text/html; charset=utf-8")
			writeHeader("Content-Transfer-Encoding", "quoted-printable")
			buf.WriteString("\r\n")
			qp := quotedprintable.NewWriter(buf)
			_, _ = qp.Write([]byte(*data.HTMLBody))
			_ = qp.Close()
		} else {
			writeHeader("Content-Type", "text/plain; charset=utf-8")
			writeHeader("Content-Transfer-Encoding", "quoted-printable")
			buf.WriteString("\r\n")
			qp := quotedprintable.NewWriter(buf)
			_, _ = qp.Write([]byte(*data.TextBody))
			_ = qp.Close()
		}
		return nil
	}

	if !hasAttachments && hasBothBodies {
		alt := multipart.NewWriter(buf)
		writeHeader("Content-Type", fmt.Sprintf("multipart/alternative; boundary=%q", alt.Boundary()))
		buf.WriteString("\r\n")
		if err := writeQPPart(alt, "text/plain; charset=utf-8", *data.TextBody); err != nil {
			return err
		}
		if err := writeQPPart(alt, "text/html; charset=utf-8", *data.HTMLBody); err != nil {
			return err
		}
		return alt.Close()
	}

	mixed := multipart.NewWriter(buf)
	writeHeader("Content-Type", fmt.Sprintf("multipart/mixed; boundary=%q", mixed.Boundary()))
	buf.WriteString("\r\n")

	if hasBothBodies {
		var altBuf bytes.Buffer
		alt := multipart.NewWriter(&altBuf)
		if err := writeQPPart(alt, "text/plain; charset=utf-8", *data.TextBody); err != nil {
			return err
		}
		if err := writeQPPart(alt, "text/html; charset=utf-8", *data.HTMLBody); err != nil {
			return err
		}
		if err := alt.Close(); err != nil {
			return err
		}
		h := make(textproto.MIMEHeader)
		h.Set("Content-Type", fmt.Sprintf("multipart/alternative; boundary=%q", alt.Boundary()))
		pw, err := mixed.CreatePart(h)
		if err != nil {
			return err
		}
		if _, err := pw.Write(altBuf.Bytes()); err != nil {
			return err
		}
	} else if data.HTMLBody != nil {
		if err := writeQPPart(mixed, "text/html; charset=utf-8", *data.HTMLBody); err != nil {
			return err
		}
	} else if data.TextBody != nil {
		if err := writeQPPart(mixed, "text/plain; charset=utf-8", *data.TextBody); err != nil {
			return err
		}
	}

	for _, att := range data.Attachments {
		disp := "attachment"
		if att.Inline {
			disp = "inline"
		}
		h := make(textproto.MIMEHeader)
		h.Set("Content-Type", fmt.Sprintf("%s; name=%q", att.ContentType, att.Filename))
		h.Set("Content-Disposition", fmt.Sprintf("%s; filename=%q", disp, att.Filename))
		h.Set("Content-Transfer-Encoding", "base64")
		if att.ContentID != nil && *att.ContentID != "" {
			cid := strings.Trim(*att.ContentID, "<>")
			h.Set("Content-ID", "<"+cid+">")
		}
		pw, err := mixed.CreatePart(h)
		if err != nil {
			return err
		}
		encoded := base64.StdEncoding.EncodeToString(att.Content)
		for i := 0; i < len(encoded); i += 76 {
			end := i + 76
			if end > len(encoded) {
				end = len(encoded)
			}
			if _, err := pw.Write([]byte(encoded[i:end] + "\r\n")); err != nil {
				return err
			}
		}
	}

	return mixed.Close()
}
