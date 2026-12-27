package grpcserver

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"audio-ingest-service/internal/application"
	"audio-ingest-service/internal/domain"

	audiopb "github.com/DictAI/Microservices/contracts/audio"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type AudioIngestServiceServer struct {
	audiopb.UnimplementedAudioIngestServiceServer

	storage         application.Storage
	accessChecker   application.WorkspaceAccessChecker
	sessions        domain.AnonymousSessionRepository
	grants          application.AudioGrantRepository
	processingCheck func(context.Context) error
}

func NewAudioIngestServiceServer(storage application.Storage, accessChecker application.WorkspaceAccessChecker, sessions domain.AnonymousSessionRepository, grants application.AudioGrantRepository) *AudioIngestServiceServer {
	return &AudioIngestServiceServer{
		storage:       storage,
		accessChecker: accessChecker,
		sessions:      sessions,
		grants:        grants,
	}
}

func (s *AudioIngestServiceServer) GetAudio(req *audiopb.GetAudioRequest, stream audiopb.AudioIngestService_GetAudioServer) error {
	if s.storage == nil || s.accessChecker == nil || s.sessions == nil || s.grants == nil {
		return status.Error(codes.Internal, "grpc audio server is not configured")
	}
	caller, err := callerIdentity(stream.Context())
	if err != nil {
		return err
	}
	if req == nil {
		return status.Error(codes.InvalidArgument, "request is required")
	}

	workspaceID := strings.TrimSpace(req.GetWorkspaceId())
	anonymous := workspaceID == ""

	if !anonymous {
		if _, err := uuid.Parse(workspaceID); err != nil {
			return status.Error(codes.InvalidArgument, "workspace_id must be a valid UUID")
		}
	}

	audioID := strings.TrimSpace(req.GetAudioId())
	if _, err := uuid.Parse(audioID); err != nil {
		return status.Error(codes.InvalidArgument, "audio_id must be a valid UUID")
	}

	uploaderUserID := strings.TrimSpace(req.GetUploaderUserId())
	if uploaderUserID == "" {
		return status.Error(codes.InvalidArgument, "uploader_user_id is required")
	}

	// Reject non-canonical assertions instead of changing the tuple being checked.
	if workspaceID != req.GetWorkspaceId() || audioID != req.GetAudioId() || uploaderUserID != req.GetUploaderUserId() {
		return status.Error(codes.InvalidArgument, "non-canonical identity")
	}
	objectKey, err := s.authorize(stream.Context(), req, caller)
	if err != nil {
		return err
	}
	if _, ok := stream.Context().Value(sendsKey{}).(*rpcSends); !ok {
		return status.Error(codes.Internal, "audio transport lifecycle is not configured")
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	reader, err := s.storage.Get(ctx, objectKey)
	if err != nil {
		return status.Error(codes.NotFound, "audio source unavailable")
	}
	if reader == nil {
		return status.Error(codes.Internal, "audio reader unavailable")
	}
	var once sync.Once
	closeReader := func() { once.Do(func() { _ = reader.Close() }) }
	stop, joined := make(chan struct{}), make(chan struct{})
	var authErr error // Accessed by handler only after watcher is joined.
	go func() {
		defer close(joined)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				closeReader()
				return
			case <-ticker.C:
				if _, err := s.authorize(ctx, req, caller); err != nil {
					authErr = err
					cancel()
					closeReader()
					return
				}
			}
		}
	}()
	defer func() { cancel(); close(stop); closeReader(); <-joined }()
	streamError := func(err error) error {
		if ctx.Err() != nil {
			<-joined
			if authErr != nil {
				return authErr
			}
			return status.FromContextError(ctx.Err()).Err()
		}
		return err
	}
	if err := sendWithContext(ctx, stream.Context(), func() error {
		return stream.SendHeader(metadata.Pairs("dictai-audio-source", "v1"))
	}); err != nil {
		return streamError(err)
	}

	const chunkSize = 64 * 1024
	buffer := make([]byte, chunkSize)

	for {
		readBytes, readErr := reader.Read(buffer)
		if ctx.Err() != nil {
			<-joined
			if authErr != nil {
				return authErr
			}
			return status.FromContextError(ctx.Err()).Err()
		}
		if readBytes > 0 {
			content := make([]byte, readBytes)
			copy(content, buffer[:readBytes])
			if err := sendWithContext(ctx, stream.Context(), func() error {
				return stream.Send(&audiopb.AudioChunk{
					AudioId:     audioID,
					WorkspaceId: workspaceID,
					Content:     content,
				})
			}); err != nil {
				return streamError(err)
			}
		}

		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return status.Error(codes.Internal, "audio read failed")
		}
	}
}

func callerIdentity(ctx context.Context) (string, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "verified service identity required")
	}
	t, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(t.State.VerifiedChains) == 0 || len(t.State.PeerCertificates) == 0 {
		return "", status.Error(codes.Unauthenticated, "verified mTLS required")
	}
	cert := t.State.PeerCertificates[0]
	if len(cert.URIs) != 1 {
		return "", status.Error(codes.Unauthenticated, "one service URI SAN required")
	}
	return cert.URIs[0].String(), nil
}

// Only the upload-time record selects source, owner and allowed service callers.
func (s *AudioIngestServiceServer) authorize(ctx context.Context, req *audiopb.GetAudioRequest, caller string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if s.processingCheck != nil {
		if err := s.processingCheck(ctx); err != nil {
			return "", err
		}
	}
	g, err := s.grants.Lookup(ctx, req.GetAudioId())
	if err != nil {
		return "", status.Error(codes.Unavailable, "audio authorization unavailable")
	}
	if g == nil || g.Revoked || g.AudioID != req.GetAudioId() || g.OwnerID != req.GetUploaderUserId() || g.WorkspaceID != req.GetWorkspaceId() || !slices.Contains(g.Callers, caller) || g.ObjectKey == "" {
		return "", status.Error(codes.PermissionDenied, "audio delegation denied")
	}
	if g.WorkspaceID == "" {
		session, err := s.sessions.GetByAudioID(ctx, g.AudioID)
		if err != nil {
			return "", status.Error(codes.Unavailable, "session authorization unavailable")
		}
		if session == nil || session.AudioID != g.AudioID || session.OwnerUserID != g.OwnerID {
			return "", status.Error(codes.PermissionDenied, "audio ownership denied")
		}
		switch session.Status {
		case domain.SessionStatusProcessing, domain.SessionStatusReady:
			if session.ExpiresAt.IsZero() || !time.Now().Before(session.ExpiresAt) {
				return "", status.Error(codes.PermissionDenied, "source expired")
			}
		case domain.SessionStatusConfirmed:
		default:
			return "", status.Error(codes.PermissionDenied, "source inactive")
		}
	} else {
		allowed, err := s.accessChecker.CanUpload(ctx, g.WorkspaceID, g.OwnerID)
		if err != nil {
			return "", status.Error(codes.Unavailable, "workspace authorization unavailable")
		}
		if !allowed {
			return "", status.Error(codes.PermissionDenied, "workspace access denied")
		}
	}
	return g.ObjectKey, nil
}

func buildGRPCAudioObjectKey(workspaceID, audioID string, anonymous bool) string {
	if anonymous {
		return fmt.Sprintf("anonymous/%s.mp3", audioID)
	}
	return fmt.Sprintf("%s/%s.mp3", workspaceID, audioID)
}
