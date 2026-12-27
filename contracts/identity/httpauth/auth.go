// Package httpauth authenticates direct user ingress and narrow service lookups.
package httpauth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type Checker func(context.Context, string) (bool, error)

func lookupMAC(secret, stamp, method, uri, user string) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(strings.Join([]string{"sobrano:lookup:v1", stamp, method, uri, user}, "\n")))
	return h.Sum(nil)
}

// SignLookup authenticates a read-only lookup bound to its exact URI and actor.
func SignLookup(r *http.Request, secret string) {
	if len(secret) < 32 {
		return
	}
	stamp := strconv.FormatInt(time.Now().Unix(), 10)
	r.Header.Set("X-Service-Authorization", stamp+":"+hex.EncodeToString(lookupMAC(secret, stamp, r.Method, r.URL.RequestURI(), r.Header.Get("X-User-Id"))))
}
func ValidLookup(r *http.Request, secret string) bool {
	if len(secret) < 32 || r.Method != http.MethodGet {
		return false
	}
	parts := strings.Split(r.Header.Get("X-Service-Authorization"), ":")
	if len(parts) != 2 {
		return false
	}
	stamp, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || time.Now().Unix()-stamp > 30 || stamp-time.Now().Unix() > 5 {
		return false
	}
	got, err := hex.DecodeString(parts[1])
	return err == nil && hmac.Equal(got, lookupMAC(secret, parts[0], r.Method, r.URL.RequestURI(), r.Header.Get("X-User-Id")))
}
func User(header, secret string) (string, bool) {
	if secret == "" || !strings.HasPrefix(header, "Bearer ") {
		return "", false
	}
	token, err := jwt.Parse(strings.TrimPrefix(header, "Bearer "), func(*jwt.Token) (any, error) { return []byte(secret), nil }, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired(), jwt.WithIssuer("dictai-auth-v2"), jwt.WithAudience("dictai-user"))
	if err != nil || token == nil || !token.Valid {
		return "", false
	}
	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return "", false
	}
	id, ok := claims["user_id"].(string)
	return id, ok && strings.TrimSpace(id) != ""
}

// Protect rechecks database authority on every direct HTTP request. Service
// exceptions are explicit path predicates, never a blanket header bypass.
func Protect(secret string, check Checker, lookupSecret string, lookupPath func(*http.Request) bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions && r.Header.Get("Origin") != "" && r.Header.Get("Access-Control-Request-Method") != "" {
			next.ServeHTTP(w, r)
			return
		}
		user, ok := User(r.Header.Get("Authorization"), secret)
		if !ok && lookupPath != nil && lookupPath(r) && ValidLookup(r, lookupSecret) {
			user = r.Header.Get("X-User-Id")
			ok = strings.TrimSpace(user) != ""
		}
		if !ok {
			w.WriteHeader(401)
			return
		}
		if check == nil {
			w.WriteHeader(503)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		active, err := check(ctx, user)
		cancel()
		if err != nil {
			w.WriteHeader(503)
			return
		}
		if !active {
			w.WriteHeader(401)
			return
		}
		r.Header.Set("X-User-Id", user)
		r.Header.Del("X-Service-Authorization")
		next.ServeHTTP(w, r)
	})
}
func WorkspaceLookup(r *http.Request) bool {
	p := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	return r.Method == "GET" && len(p) == 3 && p[0] == "workspaces" && p[1] != "" && p[2] == "participants"
}

// The gateway signs its observed client address. Auth ignores untrusted
// X-Forwarded-For and only accepts this short-lived, request-bound assertion.
func SignClientIP(r *http.Request, secret, ip string) {
	stamp := strconv.FormatInt(time.Now().Unix(), 10)
	r.Header.Set("X-Activation-Client-IP", ip)
	r.Header.Set("X-Activation-Client-Signature", stamp+":"+hex.EncodeToString(lookupMAC("client-ip:"+secret, stamp, r.Method, r.URL.RequestURI(), ip)))
}
func ClientIP(r *http.Request, secret, fallback string) string {
	if secret == "" {
		return fallback
	}
	parts := strings.Split(r.Header.Get("X-Activation-Client-Signature"), ":")
	if len(parts) != 2 {
		return fallback
	}
	stamp, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || time.Now().Unix()-stamp > 30 || stamp-time.Now().Unix() > 5 {
		return fallback
	}
	got, err := hex.DecodeString(parts[1])
	ip := r.Header.Get("X-Activation-Client-IP")
	if err != nil || ip == "" || !hmac.Equal(got, lookupMAC("client-ip:"+secret, parts[0], r.Method, r.URL.RequestURI(), ip)) {
		return fallback
	}
	return ip
}
