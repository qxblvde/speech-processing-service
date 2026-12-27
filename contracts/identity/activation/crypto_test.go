package activation

import (
	"bytes"
	"crypto/hmac"
	"encoding/base64"
	"testing"
)

func fixtureKeys() Keys {
	return Keys{Active: "v1", Values: map[string][]byte{"v1": bytes.Repeat([]byte{7}, 32), "v0": bytes.Repeat([]byte{8}, 32)}}
}
func TestCodesAndPayloadAreBoundToIdentityAndVersion(t *testing.T) {
	keys := fixtureKeys()
	code, err := newCode()
	if err != nil || len(code) != 6 {
		t.Fatal("invalid code generator")
	}
	id, err := randomID()
	if err != nil || len(id) != 32 {
		t.Fatal("invalid challenge reference")
	}
	payload, err := keys.Seal("v1", "user", "email@example.test", id, code)
	if err != nil {
		t.Fatal(err)
	}
	payload2, err := keys.Seal("v1", "user", "email@example.test", id, code)
	if err != nil || bytes.Equal(payload, payload2) {
		t.Fatal("encryption nonce reuse")
	}
	got, err := keys.Open("v1", "user", "email@example.test", id, payload)
	if err != nil || got != code {
		t.Fatal("roundtrip failed")
	}
	for _, v := range []struct{ key, user, email, id string }{{"v0", "user", "email@example.test", id}, {"v1", "other", "email@example.test", id}, {"v1", "user", "other@example.test", id}, {"v1", "user", "email@example.test", "new"}} {
		if _, err := keys.Open(v.key, v.user, v.email, v.id, payload); err == nil {
			t.Fatal("payload substitution accepted")
		}
	}
	a, _ := keys.digest("v1", "user", "email@example.test", id, code)
	b, _ := keys.digest("v1", "user", "email@example.test", "new", code)
	if hmac.Equal(a, b) {
		t.Fatal("digest not bound to challenge")
	}
	payload[len(payload)-1] ^= 1
	if _, err := keys.Open("v1", "user", "email@example.test", id, payload); err == nil {
		t.Fatal("tampering accepted")
	}
}
func TestNormalizeEmailAndRejectInjection(t *testing.T) {
	got, err := NormalizeEmail(" User@Example.Test ")
	if err != nil || got != "user@example.test" {
		t.Fatal(got, err)
	}
	for _, value := range []string{"", "Name <user@example.test>", "user@example.test\r\nBcc: other@example.test", "a\x00@example.test"} {
		if _, err := NormalizeEmail(value); err == nil {
			t.Fatal("invalid email accepted")
		}
	}
}
func TestKeyringValidation(t *testing.T) {
	t.Setenv("AUTH_ACTIVATION_KEY_ID", "v1")
	t.Setenv("AUTH_ACTIVATION_KEYS", `{"v1":"`+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))+`"}`)
	if _, err := LoadKeys(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AUTH_ACTIVATION_KEY_ID", "missing")
	if _, err := LoadKeys(); err == nil {
		t.Fatal("missing active key accepted")
	}
	t.Setenv("AUTH_ACTIVATION_KEYS", `{"v1":"short"}`)
	if _, err := LoadKeys(); err == nil {
		t.Fatal("short key accepted")
	}
}
