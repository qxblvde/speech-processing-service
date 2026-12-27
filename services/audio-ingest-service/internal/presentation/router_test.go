package presentation

import (
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

func TestOnlyV2UploadRoutesRemainWhenV2Disabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := NewRouter("fixture-secret", slog.Default(), nil)
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"user_id": "11111111-1111-4111-8111-111111111111", "iss": "dictai-auth-v2",
		"aud": "dictai-user", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte("fixture-secret"))
	if err != nil {
		t.Fatal(err)
	}
	for _, route := range []struct {
		method, path string
		want         int
	}{
		{"POST", "/ingest/audio/upload", 404},
		{"POST", "/ingest/audio/upload/anonymous", 404},
		{"GET", "/ingest/audio/anonymous/session", 404},
		{"GET", "/ingest/audio/anonymous/session/speakers/1/fragment", 404},
		{"POST", "/ingest/audio/anonymous/session/confirm", 404},
		{"POST", "/ingest/v2/audio/upload", 503},
		{"POST", "/ingest/v2/audio/upload/anonymous", 503},
		{"GET", "/ingest/v2/audio/anonymous/session", 503},
		{"GET", "/ingest/v2/audio/audio/original", 503},
	} {
		for _, authenticated := range []bool{false, true} {
			req := httptest.NewRequest(route.method, route.path, nil)
			if authenticated {
				req.Header.Set("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			want := route.want
			if !authenticated && want == 503 {
				want = 401
			}
			if w.Code != want {
				t.Fatalf("%s %s auth=%v: got %d want %d", route.method, route.path, authenticated, w.Code, want)
			}
		}
	}
}
