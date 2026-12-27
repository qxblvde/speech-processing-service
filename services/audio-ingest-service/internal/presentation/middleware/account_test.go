package middleware

import (
	"context"
	"errors"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAccountLifecycleCheck(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		active bool
		err    error
		want   int
	}{{true, nil, 200}, {false, nil, 401}, {false, errors.New("offline"), 503}} {
		token, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"user_id": "owner", "iss": "dictai-auth-v2", "aud": "dictai-user", "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte("secret"))
		r := gin.New()
		r.Use(JWTMiddleware("secret", func(ctx context.Context, user string) (bool, error) {
			if user != "owner" {
				t.Error("identity")
			}
			return tc.active, tc.err
		}))
		r.GET("/", func(c *gin.Context) { c.Status(200) })
		req := httptest.NewRequest("GET", "/", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Fatalf("%d != %d", out.Code, tc.want)
		}
	}
}
