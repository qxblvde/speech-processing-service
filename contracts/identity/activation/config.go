package activation

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
)

// Config is shared by auth and notification. All durations are server seconds.
type Config struct {
	CodeTTL         int   `json:"code_ttl_seconds"`
	Cooldown        int   `json:"cooldown_seconds"`
	RegistrationTTL int   `json:"registration_ttl_seconds"`
	MaxAttempts     int   `json:"max_code_attempts"`
	IssueIPMax      int   `json:"issue_ip_max"`
	IssueEmailMax   int   `json:"issue_email_max"`
	IssueWindow     int   `json:"issue_window_seconds"`
	VerifyIPMax     int   `json:"verify_ip_max"`
	VerifyIPWindow  int   `json:"verify_ip_window_seconds"`
	VerifyEmailMax  int   `json:"verify_email_max"`
	VerifyWindow    int   `json:"verify_window_seconds"`
	ReplayTTL       int   `json:"confirmation_replay_seconds"`
	Retention       int   `json:"record_retention_seconds"`
	CleanupInterval int   `json:"cleanup_interval_seconds"`
	SMTPAttempts    int   `json:"smtp_attempts"`
	SMTPTimeout     int   `json:"smtp_timeout_seconds"`
	SMTPBackoff     []int `json:"smtp_backoff_seconds"`
}

func DefaultConfig() Config {
	return Config{600, 60, 1800, 5, 20, 5, 3600, 60, 900, 10, 3600, 300, 86400, 60, 3, 30, []int{30, 120}}
}
func LoadConfig() (Config, error) {
	c := DefaultConfig()
	raw := strings.TrimSpace(os.Getenv("AUTH_REGISTRATION_POLICY"))
	if raw != "" {
		if !strings.HasPrefix(raw, "{") {
			return Config{}, errors.New("registration policy must be a JSON object")
		}
		d := json.NewDecoder(strings.NewReader(raw))
		d.DisallowUnknownFields()
		if err := d.Decode(&c); err != nil {
			return Config{}, errors.New("invalid AUTH_REGISTRATION_POLICY")
		}
		var extra any
		if d.Decode(&extra) != io.EOF {
			return Config{}, errors.New("invalid AUTH_REGISTRATION_POLICY")
		}
	}
	return c, c.Validate()
}
func (c Config) Validate() error {
	for _, max := range []int{c.IssueIPMax, c.IssueEmailMax, c.VerifyIPMax, c.VerifyEmailMax} {
		if max < 1 || max > 1000000 {
			return errors.New("invalid registration quota bounds")
		}
	}
	for _, window := range []int{c.IssueWindow, c.VerifyIPWindow, c.VerifyWindow} {
		if window < 1 || window > 86400 {
			return errors.New("invalid registration window bounds")
		}
	}
	if c.Retention > 2592000 || c.CleanupInterval > 600 {
		return errors.New("invalid registration cleanup bounds")
	}

	if c.CodeTTL < 1 || c.RegistrationTTL < c.CodeTTL || c.RegistrationTTL > 86400 || c.Cooldown < 1 || c.Cooldown > c.CodeTTL || c.MaxAttempts < 1 || c.MaxAttempts > 20 || c.IssueIPMax < 1 || c.IssueEmailMax < 1 || c.IssueWindow < 1 || c.VerifyIPMax < 1 || c.VerifyIPWindow < 1 || c.VerifyEmailMax < c.MaxAttempts || c.VerifyWindow < 1 || c.ReplayTTL < 1 || c.ReplayTTL > 600 || c.Retention < 3600 || c.CleanupInterval < 1 || c.SMTPAttempts < 1 || c.SMTPAttempts > 10 || c.SMTPTimeout < 1 || c.SMTPTimeout > 60 || len(c.SMTPBackoff) != c.SMTPAttempts-1 {
		return errors.New("invalid registration policy bounds")
	}
	for _, seconds := range c.SMTPBackoff {
		if seconds < 1 || seconds > 86400 {
			return errors.New("invalid SMTP backoff")
		}
	}
	return nil
}
func (s *Store) config() Config {
	if s.Policy == nil {
		return DefaultConfig()
	}
	return *s.Policy
}
