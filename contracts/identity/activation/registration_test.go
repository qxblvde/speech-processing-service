package activation

import (
	"strings"
	"testing"
)

func TestRegistrationCapabilitiesAndFingerprints(t *testing.T) {
	keys := fixtureKeys()
	id, err := randomID()
	if err != nil {
		t.Fatal(err)
	}
	token, err := newRegistrationToken(id)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := tokenID(token)
	if err != nil || parsed != id {
		t.Fatal("invalid capability format")
	}
	for _, invalid := range []string{"", id, "r1." + id + ".short", strings.Replace(token, "r1.", "r2.", 1)} {
		if _, err = tokenID(invalid); err == nil {
			t.Fatal("accepted malformed registration token")
		}
	}
	a, _ := keys.requestDigest("v1", "user@example.test", "password-one")
	b, _ := keys.requestDigest("v1", "user@example.test", "password-two")
	if string(a) == string(b) {
		t.Fatal("fingerprint ignores new password")
	}
	a, _ = keys.tokenDigest("v1", "user@example.test", id, token)
	b, _ = keys.tokenDigest("v1", "other@example.test", id, token)
	if string(a) == string(b) {
		t.Fatal("capability is not bound to email")
	}
}
func TestRegistrationPolicyValidation(t *testing.T) {
	t.Setenv("AUTH_REGISTRATION_POLICY", "")
	cfg, err := LoadConfig()
	if err != nil || cfg.RegistrationTTL != 1800 || cfg.CodeTTL != 600 || cfg.Cooldown != 60 || cfg.MaxAttempts != 5 {
		t.Fatal("invalid defaults", err)
	}
	for _, raw := range []string{`{"registration_ttl_seconds":10}`, `{"max_code_attempts":0}`, `{"unknown":3}`, `{} {}`, `{} junk`, `{"smtp_attempts":5}`, `null`} {
		t.Setenv("AUTH_REGISTRATION_POLICY", raw)
		if _, err = LoadConfig(); err == nil {
			t.Fatal("invalid registration policy accepted:", raw)
		}
	}
	t.Setenv("AUTH_REGISTRATION_POLICY", `{"registration_ttl_seconds":2400,"code_ttl_seconds":300}`)
	cfg, err = LoadConfig()
	if err != nil || cfg.RegistrationTTL != 2400 || cfg.CodeTTL != 300 {
		t.Fatal("policy not configurable", err)
	}
}
