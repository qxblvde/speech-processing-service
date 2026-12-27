// Package activation defines the server-only email verification protocol.
package activation

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/mail"
	"os"
	"strings"
)

// Keys supports overlapping key versions during rotation. Values are 32 random
// bytes, base64 encoded. The active version is used only for new challenges.
type Keys struct {
	Active string
	Values map[string][]byte
}

func LoadKeys() (Keys, error) {
	var encoded map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("AUTH_ACTIVATION_KEYS")), &encoded); err != nil {
		return Keys{}, errors.New("AUTH_ACTIVATION_KEYS must be a JSON keyring")
	}
	k := Keys{Active: os.Getenv("AUTH_ACTIVATION_KEY_ID"), Values: map[string][]byte{}}
	for id, value := range encoded {
		b, err := base64.StdEncoding.DecodeString(value)
		if err != nil || len(b) != 32 || id == "" {
			return Keys{}, errors.New("invalid activation keyring")
		}
		k.Values[id] = b
	}
	if len(k.Values[k.Active]) != 32 {
		return Keys{}, errors.New("active activation key missing")
	}
	return k, nil
}
func NormalizeEmail(raw string) (string, error) {
	value := strings.ToLower(strings.TrimSpace(raw))
	a, err := mail.ParseAddress(value)
	if err != nil || a.Address != value || len(value) > 254 || strings.ContainsAny(value, "\r\n\x00") {
		return "", &Error{400, "invalid_email", 0}
	}
	return value, nil
}
func randomID() (string, error) {
	var b [24]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}
func newCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return "", err
	}
	return strings.Repeat("0", 6-len(n.String())) + n.String(), nil
}
func binding(user, email, id string) []byte {
	b, _ := json.Marshal([]string{"sobrano:email-activation:v1", user, email, id})
	return b
}
func (k Keys) digest(version, user, email, id, code string) ([]byte, error) {
	key := k.Values[version]
	if len(key) != 32 {
		return nil, errors.New("activation key unavailable")
	}
	h := hmac.New(sha256.New, key)
	h.Write([]byte("digest\x00"))
	h.Write(binding(user, email, id))
	h.Write([]byte{0})
	h.Write([]byte(code))
	return h.Sum(nil), nil
}
func (k Keys) aead(version string) (cipher.AEAD, error) {
	key := k.Values[version]
	if len(key) != 32 {
		return nil, errors.New("activation key unavailable")
	}
	derived := sha256.Sum256(append([]byte("sobrano:activation:encryption:v1\x00"), key...))
	block, err := aes.NewCipher(derived[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
func (k Keys) Seal(version, user, email, id, code string) ([]byte, error) {
	a, err := k.aead(version)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, a.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return nil, err
	}
	return a.Seal(nonce, nonce, []byte(code), binding(user, email, id)), nil
}
func (k Keys) Open(version, user, email, id string, payload []byte) (string, error) {
	a, err := k.aead(version)
	if err != nil {
		return "", err
	}
	if len(payload) < a.NonceSize() {
		return "", errors.New("invalid encrypted activation")
	}
	b, err := a.Open(nil, payload[:a.NonceSize()], payload[a.NonceSize():], binding(user, email, id))
	return string(b), err
}

// Error contains only stable public metadata, never a code, email or SQL error.
type Error struct {
	Status     int
	Code       string
	RetryAfter int
}

func (e *Error) Error() string { return e.Code }
func invalid() error           { return &Error{400, "invalid_code", 0} }

func (k Keys) requestDigest(key, email, password string, names ...string) ([]byte, error) {
	if len(names) > 0 && names[0] != "" {
		return k.digest(key, "registration-request", email, "v2:"+names[0], password)
	}
	return k.digest(key, "registration-request", email, "v1", password)
}
func (k Keys) tokenDigest(key, email, id, token string) ([]byte, error) {
	return k.digest(key, "registration-token", email, id, token)
}
func newRegistrationToken(id string) (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "r1." + id + "." + base64.RawURLEncoding.EncodeToString(b), nil
}
func tokenID(token string) (string, error) {
	p := strings.Split(token, ".")
	if len(p) != 3 || p[0] != "r1" || len(p[1]) != 32 || len(p[2]) != 43 {
		return "", &Error{400, "registration_invalid", 0}
	}
	id, e := base64.RawURLEncoding.DecodeString(p[1])
	secret, e2 := base64.RawURLEncoding.DecodeString(p[2])
	if e != nil || e2 != nil || len(id) != 24 || len(secret) != 32 {
		return "", &Error{400, "registration_invalid", 0}
	}
	return p[1], nil
}
