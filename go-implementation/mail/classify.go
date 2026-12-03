package mail

import (
	"regexp"
	"strings"
)

// SmtpOutcome classifies an SMTP failure into retryable, permanent, or recipient-suppress actions.
type SmtpOutcome string

const (
	OutcomeRetry     SmtpOutcome = "RETRY"
	OutcomePermanent SmtpOutcome = "PERMANENT"
	OutcomeSuppress  SmtpOutcome = "SUPPRESS"
)

// SmtpClassification captures the classified SMTP reply code, enhanced code, and reason.
type SmtpClassification struct {
	Outcome      SmtpOutcome
	Code         int
	EnhancedCode *string
	Reason       string
}

var enhancedCodeRE = regexp.MustCompile(`\b([245]\.\d{1,3}\.\d{1,3})\b`)

var suppressEnhancedCodes = map[string]bool{
	"5.1.1":  true,
	"5.1.2":  true,
	"5.1.3":  true,
	"5.1.10": true,
	"5.2.1":  true,
	"5.2.4":  true,
}

var suppressKeywords = []string{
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
}

// ExtractEnhancedCode extracts an RFC 3463 enhanced status code (e.g. "5.1.1") from message text.
func ExtractEnhancedCode(message string) *string {
	m := enhancedCodeRE.FindStringSubmatch(message)
	if len(m) < 2 {
		return nil
	}
	code := m[1]
	return &code
}

// ClassifySmtpReply classifies an SMTP reply code, message, and optional enhanced code.
func ClassifySmtpReply(code int, message string, enhancedCode *string) SmtpClassification {
	resolved := enhancedCode
	if resolved == nil {
		resolved = ExtractEnhancedCode(message)
	}
	lowered := strings.ToLower(message)

	if (code >= 400 && code < 500) || (resolved != nil && strings.HasPrefix(*resolved, "4.")) {
		return SmtpClassification{
			Outcome:      OutcomeRetry,
			Code:         code,
			EnhancedCode: resolved,
			Reason:       "transient_smtp_4xx",
		}
	}

	if code >= 500 && code < 600 {
		if resolved != nil && suppressEnhancedCodes[*resolved] {
			return SmtpClassification{
				Outcome:      OutcomeSuppress,
				Code:         code,
				EnhancedCode: resolved,
				Reason:       "hard_bounce_enhanced_code",
			}
		}
		if code == 550 || code == 551 || code == 553 {
			for _, kw := range suppressKeywords {
				if strings.Contains(lowered, kw) {
					return SmtpClassification{
						Outcome:      OutcomeSuppress,
						Code:         code,
						EnhancedCode: resolved,
						Reason:       "hard_bounce_message",
					}
				}
			}
		}
		return SmtpClassification{
			Outcome:      OutcomePermanent,
			Code:         code,
			EnhancedCode: resolved,
			Reason:       "permanent_smtp_5xx",
		}
	}

	return SmtpClassification{
		Outcome:      OutcomeRetry,
		Code:         code,
		EnhancedCode: resolved,
		Reason:       "transport_failure",
	}
}
