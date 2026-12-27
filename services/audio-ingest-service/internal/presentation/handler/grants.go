package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"audio-ingest-service/internal/application"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/gin-gonic/gin"
)

type GrantHandler struct {
	Registry *delegation.Registry
	Access   application.WorkspaceAccessChecker
}

func (h *GrantHandler) policy(ctx context.Context, s delegation.Source) error {
	if s.WorkspaceID != "" {
		if h.Access == nil {
			return delegation.ErrDenied
		}
		ok, err := h.Access.CanUpload(ctx, s.WorkspaceID, s.OwnerID)
		if err != nil {
			return err
		}
		if !ok {
			return delegation.ErrDenied
		}
		return nil
	}
	var valid bool
	err := h.Registry.DB.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM anonymous_sessions WHERE audio_id::text=$1 AND owner_user_id=$2 AND status IN('processing','ready','confirmed') AND expires_at>clock_timestamp())`, s.AudioID, s.OwnerID).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return delegation.ErrDenied
	}
	return nil
}
func (h *GrantHandler) Reissue(c *gin.Context) {
	if h == nil || h.Registry == nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	var in delegation.Reissue
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 2048)
	d := json.NewDecoder(c.Request.Body)
	d.DisallowUnknownFields()
	err := d.Decode(&in)
	var extra any
	if err != nil || d.Decode(&extra) != io.EOF || in.JobID == "" || len(in.PreviousGrantID) != 43 {
		c.Status(400)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	out, err := h.Registry.Reissue(ctx, c.Param("audio_id"), c.GetString("user_id"), c.GetHeader("Idempotency-Key"), in, h.policy)
	if errors.Is(err, delegation.ErrDenied) {
		c.JSON(409, gin.H{"error": "processing_reauthorization_denied"})
		return
	}
	if err != nil {
		c.JSON(503, gin.H{"error": "processing_reauthorization_unavailable"})
		return
	}
	c.JSON(202, out)
}
func (h *GrantHandler) Revoke(c *gin.Context) {
	if h == nil || h.Registry == nil {
		c.Status(503)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), time.Second)
	defer cancel()
	err := h.Registry.Revoke(ctx, c.Param("audio_id"), c.GetString("user_id"), c.Param("grant_id"))
	if errors.Is(err, delegation.ErrDenied) {
		c.Status(404)
		return
	}
	if err != nil {
		c.Status(503)
		return
	}
	c.Status(204)
}
