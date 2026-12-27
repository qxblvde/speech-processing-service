package presentation

import (
	"context"
	"errors"
	"log/slog"

	"audio-ingest-service/internal/presentation/handler"
	"audio-ingest-service/internal/presentation/middleware"

	"github.com/gin-gonic/gin"
)

func NewRouter(
	jwtSecret string,
	log *slog.Logger,
	v2 *handler.V2UploadHandler,
	grants ...*handler.GrantHandler,
) *gin.Engine {
	r := gin.New()
	r.Use(middleware.Recovery(log))
	r.Use(middleware.Logging(log))

	protected := r.Group("/ingest")
	versioned := protected.Group("/v2", middleware.JWTMiddleware(jwtSecret, func(ctx context.Context, user string) (bool, error) {
		if v2 != nil && v2.AccountActive != nil {
			return v2.AccountActive(ctx, user)
		}
		if v2 == nil || v2.DB == nil {
			return false, errors.New("account authority unavailable")
		}
		var active bool
		err := v2.DB.QueryRow(ctx, `SELECT account_access($1)`, user).Scan(&active)
		return active, err
	}))
	versioned.POST("/audio/upload", v2.Upload)
	versioned.POST("/audio/upload/anonymous", v2.Anonymous)
	versioned.GET("/audio/anonymous/:session_id", v2.Session)
	versioned.GET("/audio/:audio_id/original", v2.Original)
	if len(grants) == 1 && grants[0] != nil {
		versioned.POST("/audio/:audio_id/processing-grants", grants[0].Reissue)
		versioned.POST("/audio/:audio_id/processing-grants/:grant_id/revoke", grants[0].Revoke)
	}

	return r
}
