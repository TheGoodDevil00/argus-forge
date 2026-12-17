package conformance_test

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/db/migrations"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
	"github.com/TheGoodDevil00/argus-forge/go/testutil"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func conformanceDir(t *testing.T) string {
	t.Helper()
	return filepath.Join("..", "..", "..", "spec", "conformance")
}

func schemaDir(t *testing.T) string {
	t.Helper()
	return filepath.Join("..", "..", "..", "spec", "schema")
}

func loadVectorFile(t *testing.T, name string, dst any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(conformanceDir(t), name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		t.Fatalf("unmarshal %s: %v", name, err)
	}
}

func TestConformanceErrors(t *testing.T) {
	var data struct {
		Cases []struct {
			Code             string `json:"code"`
			DefaultRetryable bool   `json:"default_retryable"`
			HTTPStatus       int    `json:"http_status"`
		} `json:"cases"`
	}
	loadVectorFile(t, "errors.vectors.json", &data)

	seen := make(map[core.ErrorCode]bool)
	for _, c := range data.Cases {
		code := core.ErrorCode(c.Code)
		seen[code] = true
		if got := core.DefaultRetryable(code); got != c.DefaultRetryable {
			t.Fatalf("code %s DefaultRetryable=%v, want %v", code, got, c.DefaultRetryable)
		}
		if got := core.HTTPStatusForCode(code); got != c.HTTPStatus {
			t.Fatalf("code %s HTTPStatus=%d, want %d", code, got, c.HTTPStatus)
		}
		errObj := core.NewArgusError(code, "msg", nil, nil, nil)
		if got := core.HTTPStatusForError(errObj); got != c.HTTPStatus {
			t.Fatalf("code %s HTTPStatusForError=%d, want %d", code, got, c.HTTPStatus)
		}
	}
	for _, code := range core.AllErrorCodes() {
		if !seen[code] {
			t.Fatalf("missing error code %s in errors.vectors.json", code)
		}
	}
	if len(seen) != len(core.AllErrorCodes()) {
		t.Fatalf("error code count mismatch: got %d, want %d", len(seen), len(core.AllErrorCodes()))
	}
}

func TestConformanceRetryBackoff(t *testing.T) {
	var data struct {
		Vectors []struct {
			Name     string `json:"name"`
			Strategy string `json:"strategy"`
			Config   struct {
				DelaySeconds float64 `json:"delay_seconds"`
				BaseSeconds  float64 `json:"base_seconds"`
				MaxSeconds   float64 `json:"max_seconds"`
				Multiplier   float64 `json:"multiplier"`
				Jitter       bool    `json:"jitter"`
				Seed         *uint64 `json:"seed"`
			} `json:"config"`
			Cases []struct {
				Attempt  int      `json:"attempt"`
				Expected *float64 `json:"expected"`
				Min      *float64 `json:"min"`
				Max      *float64 `json:"max"`
			} `json:"cases"`
		} `json:"vectors"`
	}
	loadVectorFile(t, "retry-backoff.vectors.json", &data)

	for _, vec := range data.Vectors {
		var strategy resilience.BackoffStrategy
		var err error
		switch vec.Strategy {
		case "fixed":
			strategy, err = resilience.NewFixedBackoff(vec.Config.DelaySeconds)
		case "exponential":
			strategy, err = resilience.NewExponentialBackoff(
				vec.Config.BaseSeconds,
				vec.Config.MaxSeconds,
				vec.Config.Multiplier,
				vec.Config.Jitter,
				vec.Config.Seed,
			)
		case "decorrelated_jitter":
			strategy, err = resilience.NewDecorrelatedJitterBackoff(
				vec.Config.BaseSeconds,
				vec.Config.MaxSeconds,
				vec.Config.Seed,
			)
		default:
			t.Fatalf("unknown strategy %q", vec.Strategy)
		}
		if err != nil {
			t.Fatalf("%s constructor error: %v", vec.Name, err)
		}

		var prev *float64
		for _, c := range vec.Cases {
			delay, err := strategy.NextDelay(c.Attempt, prev)
			if err != nil {
				t.Fatalf("%s attempt %d error: %v", vec.Name, c.Attempt, err)
			}
			prevVal := delay
			prev = &prevVal
			if c.Expected != nil {
				if math.Abs(delay-*c.Expected) >= 1e-9 {
					t.Fatalf("%s attempt %d got %v, want %v", vec.Name, c.Attempt, delay, *c.Expected)
				}
			} else if c.Min != nil && c.Max != nil {
				if delay < *c.Min || delay > *c.Max {
					t.Fatalf("%s attempt %d delay %v out of [%v, %v]", vec.Name, c.Attempt, delay, *c.Min, *c.Max)
				}
			}
		}
	}
}

func TestConformanceCircuitBreaker(t *testing.T) {
	var data struct {
		Scenarios []struct {
			Name   string `json:"name"`
			Config struct {
				FailureThreshold       int     `json:"failure_threshold"`
				RecoveryTimeoutSeconds float64 `json:"recovery_timeout_seconds"`
				SuccessThreshold       int     `json:"success_threshold"`
				HalfOpenMaxCalls       int     `json:"half_open_max_calls"`
			} `json:"config"`
			Steps []struct {
				Action          string  `json:"action"`
				Outcome         string  `json:"outcome"`
				Seconds         float64 `json:"seconds"`
				ProbeID         string  `json:"probe_id"`
				ExpectedAllowed *bool   `json:"expected_allowed"`
				ExpectedState   string  `json:"expected_state"`
			} `json:"steps"`
		} `json:"scenarios"`
	}
	loadVectorFile(t, "circuit-breaker.vectors.json", &data)

	outcomeErr := func(outcome string) error {
		switch outcome {
		case "ok":
			return nil
		case "transient_error":
			return core.TransientError("transient", nil)
		default:
			return core.PermanentError("permanent", nil)
		}
	}

	type activeProbe struct {
		isProbe bool
		gen     uint64
		gate    chan struct{}
		outcome string
		mu      sync.Mutex
		done    chan struct{}
	}

	for _, sc := range data.Scenarios {
		clk := testutil.NewFakeClock(0.0, false)
		cb, err := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
			Name:                   sc.Name,
			FailureThreshold:       sc.Config.FailureThreshold,
			RecoveryTimeoutSeconds: sc.Config.RecoveryTimeoutSeconds,
			SuccessThreshold:       sc.Config.SuccessThreshold,
			HalfOpenMaxCalls:       sc.Config.HalfOpenMaxCalls,
			Clock:                  clk,
		})
		if err != nil {
			t.Fatalf("%s init error: %v", sc.Name, err)
		}

		probes := make(map[string]*activeProbe)
		for idx, step := range sc.Steps {
			switch step.Action {
			case "advance":
				clk.Advance(step.Seconds)
				if string(cb.State()) != step.ExpectedState {
					t.Fatalf("%s step %d: state=%s, want %s", sc.Name, idx, cb.State(), step.ExpectedState)
				}
			case "call":
				allowed := true
				callErr := cb.Call(context.Background(), func(context.Context) error {
					return outcomeErr(step.Outcome)
				})
				if core.HasCode(callErr, core.CodeCircuitOpen) {
					allowed = false
				}
				if step.ExpectedAllowed != nil && allowed != *step.ExpectedAllowed {
					t.Fatalf("%s step %d: allowed=%v, want %v", sc.Name, idx, allowed, *step.ExpectedAllowed)
				}
				if string(cb.State()) != step.ExpectedState {
					t.Fatalf("%s step %d: state=%s, want %s", sc.Name, idx, cb.State(), step.ExpectedState)
				}
			case "start_probe":
				isProbe, gen, beginErr := cb.BeginCall()
				allowed := beginErr == nil
				if allowed {
					p := &activeProbe{
						isProbe: isProbe,
						gen:     gen,
						gate:    make(chan struct{}),
						outcome: "ok",
						done:    make(chan struct{}),
					}
					probes[step.ProbeID] = p
					go func(pr *activeProbe) {
						defer close(pr.done)
						<-pr.gate
						pr.mu.Lock()
						out := pr.outcome
						pr.mu.Unlock()
						if out == "canceled" {
							cb.EndCall(pr.isProbe, pr.gen, context.Canceled, true)
						} else {
							cb.EndCall(pr.isProbe, pr.gen, outcomeErr(out), false)
						}
					}(p)
				}
				if step.ExpectedAllowed != nil && allowed != *step.ExpectedAllowed {
					t.Fatalf("%s step %d: allowed=%v, want %v", sc.Name, idx, allowed, *step.ExpectedAllowed)
				}
				if string(cb.State()) != step.ExpectedState {
					t.Fatalf("%s step %d: state=%s, want %s", sc.Name, idx, cb.State(), step.ExpectedState)
				}
			case "cancel_probe":
				p := probes[step.ProbeID]
				delete(probes, step.ProbeID)
				p.mu.Lock()
				p.outcome = "canceled"
				p.mu.Unlock()
				close(p.gate)
				<-p.done
				if string(cb.State()) != step.ExpectedState {
					t.Fatalf("%s step %d: state=%s, want %s", sc.Name, idx, cb.State(), step.ExpectedState)
				}
			case "finish_probe":
				p := probes[step.ProbeID]
				delete(probes, step.ProbeID)
				p.mu.Lock()
				p.outcome = step.Outcome
				p.mu.Unlock()
				close(p.gate)
				<-p.done
				if string(cb.State()) != step.ExpectedState {
					t.Fatalf("%s step %d: state=%s, want %s", sc.Name, idx, cb.State(), step.ExpectedState)
				}
			default:
				t.Fatalf("unsupported action %q", step.Action)
			}
		}
	}
}

func TestConformanceRateLimiter(t *testing.T) {
	var data struct {
		Config struct {
			RatePerSecond float64 `json:"rate_per_second"`
			Capacity      float64 `json:"capacity"`
		} `json:"config"`
		Steps []struct {
			At                 float64 `json:"at"`
			Key                string  `json:"key"`
			Tokens             float64 `json:"tokens"`
			ExpectedAllowed    bool    `json:"expected_allowed"`
			ExpectedRemaining  float64 `json:"expected_remaining"`
			ExpectedRetryAfter float64 `json:"expected_retry_after"`
		} `json:"steps"`
	}
	loadVectorFile(t, "rate-limiter.vectors.json", &data)

	clk := testutil.NewFakeClock(0.0, false)
	lim, err := concurrency.NewTokenBucketRateLimiter(data.Config.RatePerSecond, data.Config.Capacity, "conformance", nil, clk, nil)
	if err != nil {
		t.Fatalf("NewTokenBucketRateLimiter: %v", err)
	}
	for i, step := range data.Steps {
		clk.Advance(step.At - clk.Monotonic())
		dec, err := lim.Allow(context.Background(), step.Key, step.Tokens)
		if err != nil {
			t.Fatalf("step %d error: %v", i, err)
		}
		if dec.Allowed != step.ExpectedAllowed {
			t.Fatalf("step %d allowed=%v, want %v", i, dec.Allowed, step.ExpectedAllowed)
		}
		if math.Abs(dec.Remaining-step.ExpectedRemaining) >= 1e-6 {
			t.Fatalf("step %d remaining=%v, want %v", i, dec.Remaining, step.ExpectedRemaining)
		}
		if math.Abs(dec.RetryAfterSeconds-step.ExpectedRetryAfter) >= 1e-6 {
			t.Fatalf("step %d retry_after=%v, want %v", i, dec.RetryAfterSeconds, step.ExpectedRetryAfter)
		}
	}
}

func hydrateCursorValue(t *testing.T, raw any) any {
	t.Helper()
	if m, ok := raw.(map[string]any); ok {
		tag, _ := m["type"].(string)
		val, _ := m["value"].(string)
		switch tag {
		case "datetime":
			tm, err := time.Parse("2006-01-02T15:04:05.999999999Z07:00", val)
			if err != nil {
				t.Fatalf("parse datetime %q: %v", val, err)
			}
			return tm
		case "date":
			d, err := db.ParseDateValue(val)
			if err != nil {
				t.Fatalf("parse date %q: %v", val, err)
			}
			return d
		case "uuid":
			u, err := uuid.Parse(val)
			if err != nil {
				t.Fatalf("parse uuid %q: %v", val, err)
			}
			return u
		case "decimal":
			dec, err := decimal.NewFromString(val)
			if err != nil {
				t.Fatalf("parse decimal %q: %v", val, err)
			}
			return dec
		}
	}
	if f, ok := raw.(float64); ok && f == math.Trunc(f) {
		return int64(f)
	}
	return raw
}

func TestConformanceKeysetPagination(t *testing.T) {
	var data struct {
		RoundTrips []struct {
			Values         []any    `json:"values"`
			Direction      string   `json:"direction"`
			Directions     []string `json:"directions"`
			ExpectedCursor string   `json:"expected_cursor"`
		} `json:"round_trips"`
		InvalidCursors []string `json:"invalid_cursors"`
	}
	loadVectorFile(t, "keyset-pagination.vectors.json", &data)

	for i, item := range data.RoundTrips {
		vals := make([]any, len(item.Values))
		for j, rv := range item.Values {
			vals[j] = hydrateCursorValue(t, rv)
		}
		var dirs []db.CursorDirection
		for _, ds := range item.Directions {
			dirs = append(dirs, db.CursorDirection(ds))
		}
		encoded, err := db.EncodeCursor(vals, db.CursorDirection(item.Direction), dirs)
		if err != nil {
			t.Fatalf("roundtrip %d EncodeCursor error: %v", i, err)
		}
		if encoded != item.ExpectedCursor {
			t.Fatalf("roundtrip %d cursor mismatch:\n got: %s\nwant: %s", i, encoded, item.ExpectedCursor)
		}
		decoded, err := db.DecodeCursor(encoded)
		if err != nil {
			t.Fatalf("roundtrip %d DecodeCursor error: %v", i, err)
		}
		if string(decoded.Direction) != item.Direction {
			t.Fatalf("roundtrip %d direction=%s, want %s", i, decoded.Direction, item.Direction)
		}
		if len(decoded.Values) != len(vals) {
			t.Fatalf("roundtrip %d len=%d, want %d", i, len(decoded.Values), len(vals))
		}
	}

	for _, bad := range data.InvalidCursors {
		if _, err := db.DecodeCursor(bad); !core.HasCode(err, core.CodeConfiguration) {
			t.Fatalf("expected ConfigurationError for invalid cursor %q, got %v", bad, err)
		}
	}
}

func TestConformanceIdempotency(t *testing.T) {
	var data struct {
		Cases []struct {
			Name           string `json:"name"`
			Payload        any    `json:"payload"`
			ExpectedSHA256 string `json:"expected_sha256"`
		} `json:"cases"`
	}
	loadVectorFile(t, "idempotency.vectors.json", &data)

	for _, c := range data.Cases {
		got, err := concurrency.ComputeRequestHash(c.Payload)
		if err != nil {
			t.Fatalf("%s ComputeRequestHash error: %v", c.Name, err)
		}
		if got != c.ExpectedSHA256 {
			t.Fatalf("%s hash=%s, want %s", c.Name, got, c.ExpectedSHA256)
		}
	}

	for _, bad := range []any{
		map[string]any{"bad": math.NaN()},
		map[string]any{"bad": math.Inf(1)},
		map[string]any{"bad": []byte("bytes")},
		struct{ X int }{X: 1},
	} {
		if _, err := concurrency.ComputeRequestHash(bad); !core.HasCode(err, core.CodeConfiguration) {
			t.Fatalf("expected ConfigurationError for %#v, got %v", bad, err)
		}
	}
}

func TestConformanceSmtpClassify(t *testing.T) {
	var data struct {
		Cases []struct {
			Code     int     `json:"code"`
			Enhanced *string `json:"enhanced"`
			Message  string  `json:"message"`
			Expected string  `json:"expected"`
		} `json:"cases"`
	}
	loadVectorFile(t, "smtp-classify.vectors.json", &data)

	for i, c := range data.Cases {
		res := mail.ClassifySmtpReply(c.Code, c.Message, c.Enhanced)
		if string(res.Outcome) != c.Expected {
			t.Fatalf("case %d (%d): got %s, want %s", i, c.Code, res.Outcome, c.Expected)
		}
	}
}

func TestConformanceCanonicalSchemaParity(t *testing.T) {
	files := []string{
		"001_idempotency_keys.sql",
		"002_outbox_events.sql",
		"003_data_checkpoints.sql",
		"004_mail_suppressions.sql",
	}
	if len(migrations.CanonicalDDL) != len(files) {
		t.Fatalf("CanonicalDDL len=%d, want %d", len(migrations.CanonicalDDL), len(files))
	}
	normalize := func(s string) string {
		return strings.TrimSpace(strings.ReplaceAll(s, "\r\n", "\n"))
	}
	for i, f := range files {
		raw, err := os.ReadFile(filepath.Join(schemaDir(t), f))
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		specSQL := normalize(string(raw))
		// Strip leading comment line in spec/schema/*.sql if present
		lines := strings.Split(specSQL, "\n")
		if len(lines) > 0 && strings.HasPrefix(lines[0], "--") {
			specSQL = strings.TrimSpace(strings.Join(lines[1:], "\n"))
		}
		if normalize(migrations.CanonicalDDL[i]) != specSQL {
			t.Fatalf("schema mismatch for %s:\ngot:\n%s\nwant:\n%s", f, migrations.CanonicalDDL[i], specSQL)
		}
	}
}
