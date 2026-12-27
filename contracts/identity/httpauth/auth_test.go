package httpauth

import (
	"context"
	"errors"
	"github.com/golang-jwt/jwt/v5"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDirectIngressCannotTrustHeadersOrPendingJWT(t *testing.T) {
	const secret = "test-secret"
	lookup := strings.Repeat("s", 32)
	for _, mode := range []string{"header-only", "pending", "active", "authority-down", "wrong-issuer", "wrong-signature", "expired", "service-read", "service-write"} {
		t.Run(mode, func(t *testing.T) {
			check := func(context.Context, string) (bool, error) {
				if mode == "authority-down" {
					return false, errors.New("down")
				}
				return mode != "pending", nil
			}
			reached := false
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reached = true
				if r.Header.Get("X-User-Id") != "owner" {
					t.Error("untrusted identity forwarded")
				}
				w.WriteHeader(204)
			})
			handler := Protect(secret, check, lookup, WorkspaceLookup, next)
			req := httptest.NewRequest("GET", "/workspaces/workspace/participants", nil)
			req.Header.Set("X-User-Id", "victim")
			claims := jwt.MapClaims{"user_id": "owner", "iss": "dictai-auth-v2", "aud": "dictai-user", "exp": time.Now().Add(time.Hour).Unix()}
			key := secret
			if mode == "wrong-issuer" {
				claims["iss"] = "other"
			}
			if mode == "expired" {
				claims["exp"] = time.Now().Add(-time.Hour).Unix()
			}
			if mode == "wrong-signature" {
				key = "other"
			}
			if mode != "header-only" && !strings.HasPrefix(mode, "service-") {
				token, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
				req.Header.Set("Authorization", "Bearer "+token)
			}
			if strings.HasPrefix(mode, "service-") {
				req.Header.Set("X-User-Id", "owner")
				if mode == "service-write" {
					req.Method = "POST"
				}
				SignLookup(req, lookup)
			}
			out := httptest.NewRecorder()
			handler.ServeHTTP(out, req)
			want := 401
			if mode == "active" || mode == "service-read" {
				want = 204
			}
			if mode == "authority-down" {
				want = 503
			}
			if out.Code != want || reached != (want == 204) {
				t.Fatalf("got %d reached=%v want %d", out.Code, reached, want)
			}
		})
	}
}
func TestSignedLookupIsBoundToRequestAndActor(t *testing.T) {
	secret := strings.Repeat("s", 32)
	r := httptest.NewRequest("GET", "/workspaces/w/participants", nil)
	r.Header.Set("X-User-Id", "owner")
	SignLookup(r, secret)
	if !ValidLookup(r, secret) {
		t.Fatal("valid lookup rejected")
	}
	r.Header.Set("X-User-Id", "victim")
	if ValidLookup(r, secret) {
		t.Fatal("actor substitution accepted")
	}
	r.Header.Set("X-User-Id", "owner")
	r.URL.Path = "/workspaces/other/participants"
	if ValidLookup(r, secret) {
		t.Fatal("URI substitution accepted")
	}
}
func TestClientAddressCannotBeSpoofed(t *testing.T) {
	r := httptest.NewRequest("POST", "/auth/register", nil)
	r.Header.Set("X-Forwarded-For", "attacker")
	r.Header.Set("X-Activation-Client-IP", "attacker")
	if got := ClientIP(r, "secret", "observed"); got != "observed" {
		t.Fatal(got)
	}
	SignClientIP(r, "secret", "real")
	if got := ClientIP(r, "secret", "observed"); got != "real" {
		t.Fatal(got)
	}
	r.URL.Path = "/auth/resend-code"
	if got := ClientIP(r, "secret", "observed"); got != "observed" {
		t.Fatal("request signature replayed")
	}
}
