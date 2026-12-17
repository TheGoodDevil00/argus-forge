package httpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/jackc/pgx/v5/pgconn"
)

var execBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 512))
	},
}

// CreateOrderSingleRT executes one idempotent order + optional outbox enqueue in 1 DB round-trip.
func CreateOrderSingleRT(
	ctx context.Context,
	engine *db.DatabaseEngine,
	tableName string,
	idemKey string,
	reqHash string,
	sku string,
	ttlSeconds float64,
	sendEmail bool,
	outboxTopic string,
	outboxPayload string,
	corrID string,
	maxAttempts int,
) (string, error) {
	if engine == nil || engine.Pool() == nil {
		return "", core.ConfigurationError("DatabaseEngine is not started", nil)
	}
	if maxAttempts < 1 {
		maxAttempts = 5
	}
	const q = `SELECT outcome, order_id, response_json
FROM argus_create_order_idempotent($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

	var outcome string
	var orderID int64
	var respJSON *string
	var lastErr error
	for range 3 {
		err := engine.Pool().QueryRow(
			ctx,
			q,
			tableName,
			idemKey,
			reqHash,
			sku,
			ttlSeconds,
			sendEmail,
			outboxTopic,
			outboxPayload,
			corrID,
			maxAttempts,
		).Scan(&outcome, &orderID, &respJSON)
		if err == nil {
			lastErr = nil
			break
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "40001" {
			lastErr = err
			continue
		}
		return "", err
	}
	if lastErr != nil {
		return "", core.ConflictError("Idempotency concurrent race; retry request", map[string]any{"key": idemKey})
	}

	switch outcome {
	case "CONFLICT":
		return "", core.IdempotencyConflictError("Idempotency key already used with a different payload", map[string]any{"key": idemKey})
	case "IN_PROGRESS":
		return "", core.ConflictError("Request for idempotency key is still in progress", map[string]any{"key": idemKey})
	case "CREATED", "REPLAYED":
		if respJSON != nil && *respJSON != "" {
			return *respJSON, nil
		}
		return BuildOrderResponseJSON(orderID, sku), nil
	default:
		return "", core.ConfigurationError("Unexpected stored procedure outcome: "+outcome, nil)
	}
}

// BuildOrderResponseJSON formats {"order_id":N,"sku":"..."} in one pooled buffer without map allocations.
func BuildOrderResponseJSON(orderID int64, sku string) string {
	buf := execBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	buf.WriteString(`{"order_id":`)
	// append decimal without fmt
	var numBuf [24]byte
	numSlice := appendInt64(numBuf[:0], orderID)
	buf.Write(numSlice)
	buf.WriteString(`,"sku":`)
	_ = enc.Encode(sku)
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b[len(b)-1] = '}'
	} else {
		buf.WriteByte('}')
	}
	out := buf.String()
	if buf.Cap() <= 64*1024 {
		execBufPool.Put(buf)
	}
	return out
}

// BuildEmailOutboxPayload builds the exact JSON expected by mail.MailDeliveryQueue with an __ORDER_ID__ placeholder.
func BuildEmailOutboxPayload(fromEmail, toEmail, textBody string) string {
	buf := execBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)

	writeJSONStr := func(s string) {
		_ = enc.Encode(s)
		b := buf.Bytes()
		if len(b) > 0 && b[len(b)-1] == '\n' {
			buf.Truncate(len(b) - 1)
		}
	}

	buf.WriteString(`{"sender":{"address":`)
	writeJSONStr(fromEmail)
	buf.WriteString(`,"display_name":null},"to":[{"address":`)
	writeJSONStr(toEmail)
	buf.WriteString(`,"display_name":null}],"cc":[],"bcc":[],"reply_to":null,"subject":"Order __ORDER_ID__","text_body":`)
	writeJSONStr(textBody)
	buf.WriteString(`,"html_body":null,"headers":{},"attachments":[]}`)
	out := buf.String()
	if buf.Cap() <= 64*1024 {
		execBufPool.Put(buf)
	}
	return out
}

func appendInt64(dst []byte, n int64) []byte {
	if n == 0 {
		return append(dst, '0')
	}
	neg := n < 0
	var u uint64
	if neg {
		u = uint64(-n)
	} else {
		u = uint64(n)
	}
	var tmp [20]byte
	i := len(tmp)
	for u > 0 {
		i--
		tmp[i] = byte('0' + u%10)
		u /= 10
	}
	if neg {
		i--
		tmp[i] = '-'
	}
	return append(dst, tmp[i:]...)
}

func WriteRetryAfterHeaders(h map[string][]string, err error) {
	var ae *core.ArgusError
	if !errors.As(err, &ae) || ae == nil {
		return
	}
	switch ae.Code {
	case core.CodeRateLimit, core.CodeBackpressure, core.CodeCircuitOpen, core.CodeRetryExhausted:
		h["Retry-After"] = []string{"1"}
	}
}

func IsTransientPGError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	return strings.Contains(err.Error(), "40001")
}
