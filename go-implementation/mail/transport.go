package mail

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"net/smtp"
	"net/textproto"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// SmtpSettings configures pooled SMTP delivery and TLS authentication.
type SmtpSettings struct {
	Host                    string
	Port                    int
	Username                *string
	Password                *core.SecretStr
	UseTLS                  bool
	StartTLS                bool
	TimeoutSeconds          float64
	MaxConnections          int
	MaxConnectionAgeSeconds float64
	CAFile                  *string
	ClientCert              *string
	ClientKey               *string
}

// DefaultSmtpSettings returns SmtpSettings with Argus defaults.
func DefaultSmtpSettings(host string, port int) SmtpSettings {
	if port == 0 {
		port = 587
	}
	return SmtpSettings{
		Host:                    host,
		Port:                    port,
		StartTLS:                true,
		TimeoutSeconds:          15.0,
		MaxConnections:          5,
		MaxConnectionAgeSeconds: 300.0,
	}
}

// Validate checks SmtpSettings invariants.
func (s *SmtpSettings) Validate() error {
	if s.Host == "" {
		return core.ConfigurationError("SMTP host must be non-empty", nil)
	}
	if s.Port == 0 {
		s.Port = 587
	}
	if s.Port < 1 || s.Port > 65535 {
		return core.ConfigurationError("SMTP port must be between 1 and 65535", map[string]any{"port": s.Port})
	}
	if s.UseTLS && s.StartTLS {
		return core.ConfigurationError("use_tls and start_tls are mutually exclusive", nil)
	}
	if s.TimeoutSeconds == 0 {
		s.TimeoutSeconds = 15.0
	}
	if math.IsNaN(s.TimeoutSeconds) || math.IsInf(s.TimeoutSeconds, 0) || s.TimeoutSeconds <= 0 {
		return core.ConfigurationError("timeout_seconds must be a finite number > 0", nil)
	}
	if s.MaxConnections == 0 {
		s.MaxConnections = 5
	}
	if s.MaxConnections < 1 {
		return core.ConfigurationError("max_connections must be >= 1", nil)
	}
	if s.MaxConnectionAgeSeconds == 0 {
		s.MaxConnectionAgeSeconds = 300.0
	}
	if math.IsNaN(s.MaxConnectionAgeSeconds) || math.IsInf(s.MaxConnectionAgeSeconds, 0) || s.MaxConnectionAgeSeconds <= 0 {
		return core.ConfigurationError("max_connection_age_seconds must be a finite number > 0", nil)
	}
	return nil
}

// BuildTLSConfig constructs a *tls.Config if TLS/STARTTLS or custom certs are enabled.
func (s *SmtpSettings) BuildTLSConfig() (*tls.Config, error) {
	if !s.UseTLS && !s.StartTLS && s.CAFile == nil && s.ClientCert == nil {
		return nil, nil
	}
	cfg := &tls.Config{
		ServerName: s.Host,
		MinVersion: tls.VersionTLS12,
	}
	if s.CAFile != nil && *s.CAFile != "" {
		pemBytes, err := os.ReadFile(*s.CAFile)
		if err != nil {
			return nil, core.ConfigurationError(fmt.Sprintf("Failed to read SMTP CA file: %v", err), nil)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, core.ConfigurationError("Invalid SMTP CA certificate PEM", nil)
		}
		cfg.RootCAs = pool
	}
	if s.ClientCert != nil && *s.ClientCert != "" {
		keyFile := *s.ClientCert
		if s.ClientKey != nil && *s.ClientKey != "" {
			keyFile = *s.ClientKey
		}
		cert, err := tls.LoadX509KeyPair(*s.ClientCert, keyFile)
		if err != nil {
			return nil, core.ConfigurationError(fmt.Sprintf("Failed to load SMTP client certificate: %v", err), nil)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// SmtpSettingsFromEnv loads SmtpSettings from environment variables (default prefix ARGUS_SMTP_).
func SmtpSettingsFromEnv(env map[string]string, prefix string) (SmtpSettings, error) {
	if prefix == "" {
		prefix = "ARGUS_SMTP_"
	}
	reader := core.NewEnvReader(env, prefix)
	host, err := reader.RequireStr("HOST")
	if err != nil {
		return SmtpSettings{}, err
	}
	one := 1
	minTimeout := 0.001
	port, err := reader.GetInt("PORT", 587, &one)
	if err != nil {
		return SmtpSettings{}, err
	}
	useTLS, err := reader.GetBool("USE_TLS", false)
	if err != nil {
		return SmtpSettings{}, err
	}
	startTLS, err := reader.GetBool("START_TLS", true)
	if err != nil {
		return SmtpSettings{}, err
	}
	timeout, err := reader.GetFloat("TIMEOUT_SECONDS", 15.0, &minTimeout)
	if err != nil {
		return SmtpSettings{}, err
	}
	maxConns, err := reader.GetInt("MAX_CONNECTIONS", 5, &one)
	if err != nil {
		return SmtpSettings{}, err
	}
	maxAge, err := reader.GetFloat("MAX_CONNECTION_AGE_SECONDS", 300.0, &minTimeout)
	if err != nil {
		return SmtpSettings{}, err
	}

	var userPtr *string
	if u := reader.GetStr("USERNAME", ""); u != "" {
		userPtr = &u
	}
	var pwPtr *core.SecretStr
	if pw := reader.GetStr("PASSWORD", ""); pw != "" {
		s := core.NewSecretStr(pw)
		pwPtr = &s
	}
	strOpt := func(k string) *string {
		if v := reader.GetStr(k, ""); v != "" {
			return &v
		}
		return nil
	}

	cfg := SmtpSettings{
		Host:                    host,
		Port:                    port,
		Username:                userPtr,
		Password:                pwPtr,
		UseTLS:                  useTLS,
		StartTLS:                startTLS,
		TimeoutSeconds:          timeout,
		MaxConnections:          maxConns,
		MaxConnectionAgeSeconds: maxAge,
		CAFile:                  strOpt("CA_FILE"),
		ClientCert:              strOpt("CLIENT_CERT"),
		ClientKey:               strOpt("CLIENT_KEY"),
	}
	if err := cfg.Validate(); err != nil {
		return SmtpSettings{}, err
	}
	return cfg, nil
}

// SmtpTransportError represents an SMTP delivery failure with classified outcome and suppression metadata.
type SmtpTransportError struct {
	Err                *core.ArgusError
	Classification     SmtpClassification
	Recipients         []string
	SuppressRecipients []string
	PartialSuccess     bool
}

// NewSmtpTransportError constructs a classified SmtpTransportError.
func NewSmtpTransportError(
	message string,
	classification SmtpClassification,
	recipients []string,
	suppressRecipients []string,
	partialSuccess bool,
	cause error,
) *SmtpTransportError {
	retryable := classification.Outcome == OutcomeRetry
	var enh any
	if classification.EnhancedCode != nil {
		enh = *classification.EnhancedCode
	}
	ae := core.ExternalDependencyError(message, &retryable, map[string]any{
		"smtp_code":           classification.Code,
		"enhanced_code":       enh,
		"outcome":             string(classification.Outcome),
		"reason":              classification.Reason,
		"suppress_recipients": append([]string(nil), suppressRecipients...),
		"partial_success":     partialSuccess,
	}, cause)
	return &SmtpTransportError{
		Err:                ae,
		Classification:     classification,
		Recipients:         append([]string(nil), recipients...),
		SuppressRecipients: append([]string(nil), suppressRecipients...),
		PartialSuccess:     partialSuccess,
	}
}

func (e *SmtpTransportError) Error() string { return e.Err.Error() }
func (e *SmtpTransportError) Unwrap() error { return e.Err }

// MailTransport abstracts email transport delivery (real SMTP or test fakes).
type MailTransport interface {
	Send(ctx context.Context, message EmailMessageData) (string, error)
}

const smtpIdleCheckSeconds = 5.0

var mimeBufPool = sync.Pool{
	New: func() any {
		return new(bytes.Buffer)
	},
}

type pooledSMTPClient struct {
	client     *smtp.Client
	conn       net.Conn
	createdAt  float64
	lastUsedAt float64
}

// SmtpTransport provides a pooled, concurrency-bounded SMTP client implementing core.Lifecycle.
type SmtpTransport struct {
	settings  SmtpSettings
	name      string
	clock     core.Clock
	metrics   core.Metrics
	tlsConfig *tls.Config
	limiter   *concurrency.ConcurrencyLimiter
	sentTags  core.Tags

	mu     sync.Mutex
	pool   chan *pooledSMTPClient
	closed atomic.Bool
}

// NewSmtpTransport validates settings and creates an SmtpTransport.
func NewSmtpTransport(settings SmtpSettings, name string, clock core.Clock, metrics core.Metrics) (*SmtpTransport, error) {
	if err := settings.Validate(); err != nil {
		return nil, err
	}
	if name == "" {
		name = "smtp"
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	tlsCfg, err := settings.BuildTLSConfig()
	if err != nil {
		return nil, err
	}
	wait := settings.TimeoutSeconds
	limiter, err := concurrency.NewConcurrencyLimiter(settings.MaxConnections, name+"-pool", &wait, clock, metrics)
	if err != nil {
		return nil, err
	}
	return &SmtpTransport{
		settings:  settings,
		name:      name,
		clock:     clock,
		metrics:   metrics,
		tlsConfig: tlsCfg,
		limiter:   limiter,
		sentTags:  core.Tags{"transport": name},
		pool:      make(chan *pooledSMTPClient, settings.MaxConnections),
	}, nil
}

func (t *SmtpTransport) Name() string { return t.name }

func (t *SmtpTransport) connect(ctx context.Context, timeoutSeconds float64) (*pooledSMTPClient, error) {
	addr := net.JoinHostPort(t.settings.Host, strconv.Itoa(t.settings.Port))
	dialer := net.Dialer{Timeout: time.Duration(timeoutSeconds * float64(time.Second))}

	var conn net.Conn
	var err error
	if t.settings.UseTLS {
		tlsDialer := &tls.Dialer{NetDialer: &dialer, Config: t.tlsConfig}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}

	_ = conn.SetDeadline(time.Now().Add(time.Duration(timeoutSeconds * float64(time.Second))))
	client, err := smtp.NewClient(conn, t.settings.Host)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := client.Hello("localhost"); err != nil {
		_ = client.Close()
		return nil, err
	}
	if t.settings.StartTLS && t.tlsConfig != nil {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(t.tlsConfig); err != nil {
				_ = client.Close()
				return nil, err
			}
		}
	}
	if t.settings.Username != nil && *t.settings.Username != "" {
		pw := ""
		if t.settings.Password != nil {
			pw = t.settings.Password.SecretValue()
		}
		auth := smtp.PlainAuth("", *t.settings.Username, pw, t.settings.Host)
		if err := client.Auth(auth); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	_ = conn.SetDeadline(time.Time{})
	now := t.clock.Monotonic()
	return &pooledSMTPClient{
		client:     client,
		conn:       conn,
		createdAt:  now,
		lastUsedAt: now,
	}, nil
}

func closeQuietly(entry *pooledSMTPClient) {
	if entry == nil || entry.client == nil {
		return
	}
	_ = entry.conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
	if err := entry.client.Quit(); err != nil {
		_ = entry.client.Close()
	}
}

func (t *SmtpTransport) checkout(ctx context.Context, timeoutSeconds float64) (*pooledSMTPClient, error) {
	now := t.clock.Monotonic()
	for {
		select {
		case entry := <-t.pool:
			if now-entry.createdAt >= t.settings.MaxConnectionAgeSeconds {
				closeQuietly(entry)
				continue
			}
			// Only spend a NOOP round-trip when the pooled connection has been idle beyond smtpIdleCheckSeconds.
			if now-entry.lastUsedAt >= smtpIdleCheckSeconds {
				_ = entry.conn.SetDeadline(time.Now().Add(time.Duration(timeoutSeconds * float64(time.Second))))
				if err := entry.client.Noop(); err != nil {
					closeQuietly(entry)
					continue
				}
				_ = entry.conn.SetDeadline(time.Time{})
			}
			return entry, nil
		default:
			return t.connect(ctx, timeoutSeconds)
		}
	}
}

func (t *SmtpTransport) release(entry *pooledSMTPClient, healthy bool) {
	if entry == nil {
		return
	}
	_ = entry.conn.SetDeadline(time.Time{})
	if !t.closed.Load() && healthy {
		select {
		case t.pool <- entry:
			return
		default:
		}
	}
	_ = entry.client.Close()
}

// Start opens and validates an initial SMTP connection in the pool.
func (t *SmtpTransport) Start(ctx context.Context) error {
	t.closed.Store(false)
	entry, err := t.connect(ctx, t.settings.TimeoutSeconds)
	if err != nil {
		return t.wrapError(err, nil)
	}
	t.release(entry, true)
	return nil
}

// Stop closes all pooled SMTP connections.
func (t *SmtpTransport) Stop(_ context.Context) error {
	t.closed.Store(true)
	for {
		select {
		case entry := <-t.pool:
			closeQuietly(entry)
		default:
			return nil
		}
	}
}

// HealthCheck probes the SMTP server with NOOP.
func (t *SmtpTransport) HealthCheck(ctx context.Context) core.HealthReport {
	release, err := t.limiter.Acquire(ctx, nil)
	if err != nil {
		return core.NewHealthReport(t.name, core.HealthUnhealthy, map[string]any{"error": err.Error()})
	}
	defer release()

	entry, err := t.checkout(ctx, t.settings.TimeoutSeconds)
	if err != nil {
		return core.NewHealthReport(t.name, core.HealthUnhealthy, map[string]any{"error": err.Error()})
	}
	_ = entry.conn.SetDeadline(time.Now().Add(time.Duration(t.settings.TimeoutSeconds * float64(time.Second))))
	noopErr := entry.client.Noop()
	if noopErr != nil {
		t.release(entry, false)
		return core.NewHealthReport(t.name, core.HealthUnhealthy, map[string]any{"error": noopErr.Error()})
	}
	t.release(entry, true)
	return core.NewHealthReport(t.name, core.HealthHealthy, nil)
}

func classifyRecipientFailures(failures []struct {
	recipient string
	code      int
	msg       string
}) (SmtpClassification, []string) {
	var suppress []string
	var classifications []SmtpClassification
	for _, f := range failures {
		cls := ClassifySmtpReply(f.code, f.msg, nil)
		classifications = append(classifications, cls)
		if cls.Outcome == OutcomeSuppress {
			suppress = append(suppress, f.recipient)
		}
	}
	chosen := classifications[0]
	for _, c := range classifications {
		if c.Outcome == OutcomeSuppress {
			chosen = c
			break
		}
		if c.Outcome == OutcomePermanent {
			chosen = c
		}
	}
	return chosen, suppress
}

func (t *SmtpTransport) wrapError(err error, recipients []string) *SmtpTransportError {
	var tpErr *textproto.Error
	if errors.As(err, &tpErr) {
		cls := ClassifySmtpReply(tpErr.Code, tpErr.Msg, nil)
		var suppress []string
		if cls.Outcome == OutcomeSuppress && len(recipients) == 1 {
			suppress = append(suppress, recipients...)
		}
		return NewSmtpTransportError(
			fmt.Sprintf("SMTP rejected message (%d): %s", tpErr.Code, tpErr.Msg),
			cls,
			recipients,
			suppress,
			false,
			err,
		)
	}
	cls := ClassifySmtpReply(-1, err.Error(), nil)
	return NewSmtpTransportError(
		fmt.Sprintf("SMTP transport error: %v", err),
		cls,
		recipients,
		nil,
		false,
		err,
	)
}

// Send builds MIME bytes and transmits the message over a pooled SMTP connection.
func (t *SmtpTransport) Send(ctx context.Context, message EmailMessageData) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	op := core.FromContext(ctx)
	if op != nil {
		if err := op.CheckActive(t.clock); err != nil {
			return "", err
		}
	}

	mimeBuf := mimeBufPool.Get().(*bytes.Buffer)
	mimeBuf.Reset()
	if err := BuildMimeMessageTo(mimeBuf, message); err != nil {
		if mimeBuf.Cap() <= 256*1024 {
			mimeBufPool.Put(mimeBuf)
		}
		return "", NewSmtpTransportError(
			fmt.Sprintf("Invalid email message: %v", err),
			ClassifySmtpReply(501, err.Error(), nil),
			message.AllRecipients(),
			nil,
			false,
			err,
		)
	}
	rawMIME := mimeBuf.Bytes()
	defer func() {
		if mimeBuf.Cap() <= 256*1024 {
			mimeBufPool.Put(mimeBuf)
		}
	}()

	releasePermit, err := t.limiter.Acquire(ctx, op)
	if err != nil {
		return "", err
	}
	defer releasePermit()

	effectiveTimeout := t.settings.TimeoutSeconds
	if op != nil {
		if rem := op.RemainingSeconds(t.clock); rem != nil && *rem < effectiveTimeout {
			effectiveTimeout = *rem
		}
	}

	entry, err := t.checkout(ctx, effectiveTimeout)
	if err != nil {
		return "", t.wrapError(err, message.AllRecipients())
	}

	healthy := false
	defer func() {
		t.release(entry, healthy)
	}()

	_ = entry.conn.SetDeadline(time.Now().Add(time.Duration(effectiveTimeout * float64(time.Second))))

	if err := entry.client.Mail(message.Sender.Address); err != nil {
		var tpErr *textproto.Error
		if errors.As(err, &tpErr) && tpErr.Code != 421 {
			_ = entry.client.Reset()
			healthy = true
		}
		return "", t.wrapError(err, message.AllRecipients())
	}

	recipients := message.AllRecipients()
	var rcptFailures []struct {
		recipient string
		code      int
		msg       string
	}
	accepted := 0
	for _, rcpt := range recipients {
		if err := entry.client.Rcpt(rcpt); err != nil {
			var tpErr *textproto.Error
			if errors.As(err, &tpErr) {
				rcptFailures = append(rcptFailures, struct {
					recipient string
					code      int
					msg       string
				}{recipient: rcpt, code: tpErr.Code, msg: tpErr.Msg})
			} else {
				return "", t.wrapError(err, recipients)
			}
		} else {
			accepted++
		}
	}

	if len(rcptFailures) > 0 && accepted == 0 {
		_ = entry.client.Reset()
		healthy = true
		cls, suppress := classifyRecipientFailures(rcptFailures)
		failedRecips := make([]string, len(rcptFailures))
		for i, f := range rcptFailures {
			failedRecips[i] = f.recipient
		}
		return "", NewSmtpTransportError("SMTP refused all recipients", cls, failedRecips, suppress, false, nil)
	}

	w, err := entry.client.Data()
	if err != nil {
		var tpErr *textproto.Error
		if errors.As(err, &tpErr) && tpErr.Code != 421 {
			_ = entry.client.Reset()
			healthy = true
		}
		return "", t.wrapError(err, recipients)
	}
	if _, err := w.Write(rawMIME); err != nil {
		return "", t.wrapError(err, recipients)
	}
	if err := w.Close(); err != nil {
		var tpErr *textproto.Error
		if errors.As(err, &tpErr) && tpErr.Code != 421 {
			_ = entry.client.Reset()
			healthy = true
		}
		return "", t.wrapError(err, recipients)
	}

	// Clean DATA terminator already resets SMTP envelope state per RFC 5321; skip redundant RSET round-trip.
	entry.lastUsedAt = t.clock.Monotonic()
	healthy = true

	if len(rcptFailures) > 0 {
		cls, suppress := classifyRecipientFailures(rcptFailures)
		failedRecips := make([]string, len(rcptFailures))
		for i, f := range rcptFailures {
			failedRecips[i] = f.recipient
		}
		return "", NewSmtpTransportError(
			fmt.Sprintf("SMTP partial recipient refusal (%d failed)", len(rcptFailures)),
			cls,
			failedRecips,
			suppress,
			true,
			nil,
		)
	}

	t.metrics.Increment("smtp_sent_total", 1, t.sentTags)
	return fmt.Sprintf("250 OK (%s)", message.Subject), nil
}
