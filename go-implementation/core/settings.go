package core

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
)

// SecretStr wraps sensitive credentials so String/GoString/MarshalJSON redact them.
type SecretStr struct {
	value string
}

// NewSecretStr wraps a raw secret string.
func NewSecretStr(v string) SecretStr {
	return SecretStr{value: v}
}

// SecretValue explicitly extracts the underlying secret string.
func (s SecretStr) SecretValue() string {
	return s.value
}

func (s SecretStr) String() string {
	return "***"
}

func (s SecretStr) GoString() string {
	return "SecretStr('***')"
}

func (s SecretStr) MarshalJSON() ([]byte, error) {
	return json.Marshal("***")
}

// IsSet reports whether the wrapped secret is non-empty.
func (s SecretStr) IsSet() bool {
	return s.value != ""
}

// EnvReader reads and validates typed environment variables with a shared prefix.
type EnvReader struct {
	env    map[string]string
	useOS  bool
	prefix string
}

// NewEnvReader creates an EnvReader; if env is nil it reads from os.LookupEnv.
func NewEnvReader(env map[string]string, prefix string) *EnvReader {
	if prefix == "" {
		prefix = "ARGUS_"
	}
	return &EnvReader{
		env:    env,
		useOS:  env == nil,
		prefix: prefix,
	}
}

func (r *EnvReader) key(name string) string {
	return r.prefix + strings.ToUpper(name)
}

func (r *EnvReader) raw(name string) (string, bool) {
	k := r.key(name)
	var val string
	var ok bool
	if r.useOS {
		val, ok = os.LookupEnv(k)
	} else {
		val, ok = r.env[k]
	}
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return "", false
	}
	return trimmed, true
}

func (r *EnvReader) RequireStr(name string) (string, error) {
	val, ok := r.raw(name)
	if !ok {
		return "", ConfigurationError(fmt.Sprintf("Missing required environment variable: %s", r.key(name)), map[string]any{
			"env_var": r.key(name),
		})
	}
	return val, nil
}

func (r *EnvReader) GetStr(name, def string) string {
	if val, ok := r.raw(name); ok {
		return val
	}
	return def
}

func (r *EnvReader) GetInt(name string, def int, minValue *int) (int, error) {
	val := def
	if raw, ok := r.raw(name); ok {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return 0, ConfigurationError(fmt.Sprintf("Invalid integer for %s", r.key(name)), map[string]any{
				"env_var": r.key(name),
				"value":   raw,
			})
		}
		val = parsed
	}
	if minValue != nil && val < *minValue {
		return 0, ConfigurationError(fmt.Sprintf("%s must be >= %d", r.key(name), *minValue), map[string]any{
			"env_var":   r.key(name),
			"value":     val,
			"min_value": *minValue,
		})
	}
	return val, nil
}

func (r *EnvReader) GetFloat(name string, def float64, minValue *float64) (float64, error) {
	val := def
	rawStr := ""
	if raw, ok := r.raw(name); ok {
		rawStr = raw
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return 0, ConfigurationError(fmt.Sprintf("Invalid float for %s", r.key(name)), map[string]any{
				"env_var": r.key(name),
				"value":   raw,
			})
		}
		val = parsed
	}
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return 0, ConfigurationError(fmt.Sprintf("%s must be a finite float", r.key(name)), map[string]any{
			"env_var": r.key(name),
			"value":   rawStr,
		})
	}
	if minValue != nil && val < *minValue {
		return 0, ConfigurationError(fmt.Sprintf("%s must be >= %v", r.key(name), *minValue), map[string]any{
			"env_var":   r.key(name),
			"value":     val,
			"min_value": *minValue,
		})
	}
	return val, nil
}

func (r *EnvReader) GetBool(name string, def bool) (bool, error) {
	raw, ok := r.raw(name)
	if !ok {
		return def, nil
	}
	switch strings.ToLower(raw) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, ConfigurationError(fmt.Sprintf("Invalid Boolean for %s", r.key(name)), map[string]any{
			"env_var": r.key(name),
			"value":   raw,
		})
	}
}

func (r *EnvReader) GetOptionalBool(name string) (*bool, error) {
	if _, ok := r.raw(name); !ok {
		return nil, nil
	}
	v, err := r.GetBool(name, false)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func (r *EnvReader) RequireSecret(name string) (SecretStr, error) {
	v, err := r.RequireStr(name)
	if err != nil {
		return SecretStr{}, err
	}
	return NewSecretStr(v), nil
}

func (r *EnvReader) GetSecret(name, def string) SecretStr {
	return NewSecretStr(r.GetStr(name, def))
}

// CoreSettings holds baseline service metadata and default timeout budgets.
type CoreSettings struct {
	ServiceName           string
	Environment           string
	LogLevel              string
	DefaultTimeoutSeconds float64
}

// Validate normalizes and checks CoreSettings invariants.
func (s *CoreSettings) Validate() error {
	if s.ServiceName == "" {
		s.ServiceName = "argus-forge"
	}
	if s.Environment == "" {
		s.Environment = "development"
	}
	if s.LogLevel == "" {
		s.LogLevel = "INFO"
	}
	lvl, err := ParseLogLevel(s.LogLevel)
	if err != nil {
		return err
	}
	s.LogLevel = lvl.String()
	if s.DefaultTimeoutSeconds == 0 {
		s.DefaultTimeoutSeconds = 30.0
	}
	if math.IsNaN(s.DefaultTimeoutSeconds) || math.IsInf(s.DefaultTimeoutSeconds, 0) || s.DefaultTimeoutSeconds <= 0 {
		return ConfigurationError("default_timeout_seconds must be a finite number > 0", map[string]any{
			"default_timeout_seconds": s.DefaultTimeoutSeconds,
		})
	}
	return nil
}

// CoreSettingsFromEnv loads and validates CoreSettings from environment variables.
func CoreSettingsFromEnv(env map[string]string, prefix string) (CoreSettings, error) {
	reader := NewEnvReader(env, prefix)
	minTimeout := 0.001
	timeout, err := reader.GetFloat("DEFAULT_TIMEOUT_SECONDS", 30.0, &minTimeout)
	if err != nil {
		return CoreSettings{}, err
	}
	cfg := CoreSettings{
		ServiceName:           reader.GetStr("SERVICE_NAME", "argus-forge"),
		Environment:           reader.GetStr("ENVIRONMENT", "development"),
		LogLevel:              reader.GetStr("LOG_LEVEL", "INFO"),
		DefaultTimeoutSeconds: timeout,
	}
	if err := cfg.Validate(); err != nil {
		return CoreSettings{}, err
	}
	return cfg, nil
}
