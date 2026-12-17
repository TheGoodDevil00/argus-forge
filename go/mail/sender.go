package mail

import (
	"context"
	"errors"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
)

// SendResult describes the outcome of a MailSender.Send call.
type SendResult struct {
	Sent                 bool
	MessageID            *string
	SuppressedRecipients []string
}

// MailSenderConfig configures MailSender resilience and suppression pipelines.
type MailSenderConfig struct {
	SuppressionStore SuppressionStore
	RateLimiter      concurrency.RateLimiter
	RateLimitKey     string
	CircuitBreaker   *resilience.CircuitBreaker
	RetryPolicy      *resilience.RetryPolicy
	Clock            core.Clock
	Metrics          core.Metrics
	Logger           *core.JsonLogger
}

// MailSender filters suppressed recipients, enforces rate/breaker/retry policies, and auto-suppresses hard bounces.
type MailSender struct {
	transport    MailTransport
	suppression  SuppressionStore
	rateLimiter  concurrency.RateLimiter
	rateLimitKey string
	breaker      *resilience.CircuitBreaker
	retryPolicy  *resilience.RetryPolicy
	metrics      core.Metrics
	logger       *core.JsonLogger
}

// NewMailSender creates a MailSender wrapping transport.
func NewMailSender(transport MailTransport, cfg MailSenderConfig) (*MailSender, error) {
	if transport == nil {
		return nil, core.ConfigurationError("MailTransport must be non-nil", nil)
	}
	if cfg.RateLimitKey == "" {
		cfg.RateLimitKey = "smtp"
	}
	if cfg.Clock == nil {
		cfg.Clock = core.DefaultClock
	}
	if cfg.Metrics == nil {
		cfg.Metrics = core.DefaultNoopMetrics
	}
	retryPolicy := cfg.RetryPolicy
	if retryPolicy == nil {
		b, err := resilience.NewExponentialBackoff(0.5, 10.0, 2.0, true, nil)
		if err != nil {
			return nil, err
		}
		retryPolicy, err = resilience.NewRetryPolicy(3, b, nil, cfg.Clock, cfg.Metrics, cfg.Logger)
		if err != nil {
			return nil, err
		}
	}
	return &MailSender{
		transport:    transport,
		suppression:  cfg.SuppressionStore,
		rateLimiter:  cfg.RateLimiter,
		rateLimitKey: cfg.RateLimitKey,
		breaker:      cfg.CircuitBreaker,
		retryPolicy:  retryPolicy,
		metrics:      cfg.Metrics,
		logger:       cfg.Logger,
	}, nil
}

func (s *MailSender) filterSuppressed(ctx context.Context, msg EmailMessageData) (*EmailMessageData, []string, error) {
	if s.suppression == nil {
		cp := msg
		return &cp, nil, nil
	}
	var suppressed []string
	keep := func(addrs []EmailAddress) ([]EmailAddress, error) {
		var kept []EmailAddress
		for _, a := range addrs {
			ok, err := s.suppression.IsSuppressed(ctx, a.Address)
			if err != nil {
				return nil, err
			}
			if ok {
				suppressed = append(suppressed, a.Address)
			} else {
				kept = append(kept, a)
			}
		}
		return kept, nil
	}

	keptTo, err := keep(msg.To)
	if err != nil {
		return nil, nil, err
	}
	keptCc, err := keep(msg.Cc)
	if err != nil {
		return nil, nil, err
	}
	keptBcc, err := keep(msg.Bcc)
	if err != nil {
		return nil, nil, err
	}
	if len(keptTo) == 0 && len(keptCc) == 0 && len(keptBcc) == 0 {
		return nil, suppressed, nil
	}
	if len(keptTo) == 0 {
		if len(keptCc) > 0 {
			keptTo = []EmailAddress{keptCc[0]}
			keptCc = keptCc[1:]
		} else {
			keptTo = []EmailAddress{keptBcc[0]}
			keptBcc = keptBcc[1:]
		}
	}
	filtered := msg
	filtered.To = keptTo
	filtered.Cc = keptCc
	filtered.Bcc = keptBcc
	return &filtered, suppressed, nil
}

func (s *MailSender) sendOnce(ctx context.Context, msg EmailMessageData, op *core.OperationContext) (string, error) {
	if s.rateLimiter != nil {
		if _, err := s.rateLimiter.Acquire(ctx, s.rateLimitKey, 1.0, true, op); err != nil {
			return "", err
		}
	}
	if s.breaker != nil {
		return resilience.ExecuteBreaker(ctx, s.breaker, func(c context.Context) (string, error) {
			return s.transport.Send(c, msg)
		})
	}
	return s.transport.Send(ctx, msg)
}

// Send delivers message through suppression filtering, rate limit, breaker, and retries.
func (s *MailSender) Send(ctx context.Context, message EmailMessageData) (SendResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	op := core.FromContext(ctx)
	filtered, suppressed, err := s.filterSuppressed(ctx, message)
	if err != nil {
		return SendResult{}, err
	}
	if len(suppressed) > 0 {
		s.metrics.Increment("mail_suppressed_skipped_total", float64(len(suppressed)), nil)
	}
	if filtered == nil {
		if s.logger != nil {
			s.logger.Info(ctx, "Skipped email because all recipients are suppressed", nil)
		}
		return SendResult{Sent: false, SuppressedRecipients: suppressed}, nil
	}

	resp, err := resilience.RetryExecute(ctx, s.retryPolicy, op, func(c context.Context) (string, error) {
		return s.sendOnce(c, *filtered, op)
	})
	if err != nil {
		var smtpErr *SmtpTransportError
		if s.suppression != nil && errors.As(err, &smtpErr) {
			toSuppress := append([]string(nil), smtpErr.SuppressRecipients...)
			if len(toSuppress) == 0 && smtpErr.Classification.Outcome == OutcomeSuppress && len(filtered.AllRecipients()) == 1 {
				toSuppress = filtered.AllRecipients()
			}
			detail := err.Error()
			for _, bad := range toSuppress {
				_ = s.suppression.Suppress(context.Background(), bad, ReasonHardBounce, &detail)
			}
		}
		return SendResult{}, err
	}

	s.metrics.Increment("mail_delivered_total", 1, nil)
	return SendResult{
		Sent:                 true,
		MessageID:            &resp,
		SuppressedRecipients: suppressed,
	}, nil
}
