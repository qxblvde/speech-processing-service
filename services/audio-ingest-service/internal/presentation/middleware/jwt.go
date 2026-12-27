package middleware

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

type AccountChecker func(context.Context, string) (bool, error)

func JWTMiddleware(secret string, checks ...AccountChecker) gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if secret == "" || !strings.HasPrefix(authHeader, "Bearer ") {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}

		tokenStr := strings.TrimPrefix(authHeader, "Bearer ")
		token, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
			return []byte(secret), nil
		}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired(), jwt.WithIssuer("dictai-auth-v2"), jwt.WithAudience("dictai-user"))
		if err != nil || !token.Valid {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}

		claims, ok := token.Claims.(jwt.MapClaims)
		if !ok {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}

		rawUserID, ok := claims["user_id"].(string)
		if !ok || strings.TrimSpace(rawUserID) == "" {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}

		if claimed := c.GetHeader("X-User-Id"); claimed != "" && claimed != rawUserID {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		if len(checks) > 0 {
			ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
			active, err := checks[0](ctx, rawUserID)
			cancel()
			if err != nil {
				c.AbortWithStatus(503)
				return
			}
			if !active {
				c.AbortWithStatus(401)
				return
			}
		}
		c.Set("user_id", rawUserID)
		// Older synchronous handlers consume this header, now server-owned.
		c.Request.Header.Set("X-User-Id", rawUserID)
		c.Next()
	}
}
