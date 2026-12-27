package handler

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"audio-ingest-service/internal/application"
	domainerrors "audio-ingest-service/internal/domain/errors"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type V2UploadHandler struct {
	// AccountActive overrides the account authority only for explicit alternate wiring (e.g. controlled test repositories). Production uses DB.
	AccountActive func(context.Context, string) (bool, error)
	DB            *pgxpool.Pool
	Service       *application.V2UploadService
	once          sync.Once
	active        chan struct{}
}

func (h *V2UploadHandler) Upload(c *gin.Context)    { h.upload(c, false) }
func (h *V2UploadHandler) Anonymous(c *gin.Context) { h.upload(c, true) }
func (h *V2UploadHandler) upload(c *gin.Context, anonymous bool) {
	if h == nil || h.Service == nil {
		c.JSON(503, gin.H{"error": "v2_upload_disabled"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Minute)
	defer cancel()
	h.once.Do(func() { h.active = make(chan struct{}, 1) })
	select {
	case h.active <- struct{}{}:
		defer func() { <-h.active }()
	default:
		c.Header("Retry-After", "5")
		c.JSON(429, gin.H{"error": "upload_busy"})
		return
	}
	ctx, release, err := workspacecleanup.BeginUploadScratch(ctx, h.DB)
	if err != nil {
		c.JSON(503, gin.H{"error": "upload_unavailable"})
		return
	}
	defer release()
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, (1<<30)+(1<<20))
	stopRead := context.AfterFunc(ctx, func() { _ = c.Request.Body.Close() })
	defer stopRead()
	f, fields, err := readUploadForm(ctx, c.Request)
	if err != nil {
		c.JSON(400, gin.H{"error": "audio_required"})
		return
	}
	defer f.Close()
	mixed := fields["mixed"]
	if mixed != "" && mixed != "false" && mixed != "true" {
		c.JSON(400, gin.H{"error": "invalid_mixed"})
		return
	}
	out, err := h.Service.Upload(ctx, application.V2UploadInput{OwnerID: c.GetString("user_id"), WorkspaceID: fields["workspace_id"], IdempotencyKey: c.GetHeader("Idempotency-Key"), Anonymous: anonymous, Language: fields["language"], Mixed: mixed == "true", File: f})
	if err != nil {
		switch {
		case errors.Is(err, domainerrors.ErrForbidden):
			c.JSON(403, gin.H{"error": "forbidden"})
		case errors.Is(err, application.ErrUploadConflict):
			c.JSON(409, gin.H{"error": "idempotency_conflict"})
		case errors.Is(err, domainerrors.ErrInvalidInput):
			c.JSON(400, gin.H{"error": err.Error()})
		default:
			c.JSON(503, gin.H{"error": "upload_unavailable"})
		}
		return
	}
	c.JSON(202, out)
}

func (h *V2UploadHandler) Original(c *gin.Context) {
	if h == nil || h.Service == nil {
		c.JSON(503, gin.H{"error": "v2_upload_disabled"})
		return
	}
	r, err := h.Service.Repository.Original(c.Request.Context(), c.Param("audio_id"), c.GetString("user_id"))
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, fs.ErrNotExist) {
		c.JSON(404, gin.H{"error": "audio_not_found"})
		return
	}
	if err != nil {
		c.JSON(503, gin.H{"error": "audio_unavailable"})
		return
	}
	defer r.Close()
	// Object stores can defer missing-object/network errors until the first Read.
	// Keep headers uncommitted until that read succeeds. Empty originals are invalid.
	buf := make([]byte, 32*1024)
	var n int
	for emptyReads := 0; ; emptyReads++ {
		n, err = r.Read(buf)
		if n > 0 || err != nil {
			break
		}
		if emptyReads == 99 {
			err = io.ErrNoProgress
			break
		}
	}
	if err != nil && err != io.EOF || n == 0 {
		if errors.Is(err, fs.ErrNotExist) {
			c.JSON(404, gin.H{"error": "audio_not_found"})
		} else {
			c.JSON(503, gin.H{"error": "audio_unavailable"})
		}
		return
	}
	c.Header("Content-Type", "audio/wav")
	c.Header("Content-Disposition", `attachment; filename="original.wav"`)
	c.Status(200)
	if _, err = c.Writer.Write(buf[:n]); err != nil {
		panic(http.ErrAbortHandler)
	}
	if _, err = io.CopyBuffer(c.Writer, r, buf); err != nil {
		// A status cannot be replaced after bytes have been sent. Abort HTTP/1
		// chunk framing or the HTTP/2 stream so clients observe an incomplete body.
		panic(http.ErrAbortHandler)
	}
}
func (h *V2UploadHandler) Session(c *gin.Context) {
	if h == nil || h.Service == nil {
		c.JSON(503, gin.H{"error": "v2_upload_disabled"})
		return
	}
	out, err := h.Service.Repository.Session(c.Request.Context(), c.Param("session_id"), c.GetString("user_id"))
	if errors.Is(err, pgx.ErrNoRows) {
		c.JSON(404, gin.H{"error": "session_not_found"})
		return
	}
	if err != nil {
		c.JSON(503, gin.H{"error": "status_unavailable"})
		return
	}
	c.JSON(200, out)
}
