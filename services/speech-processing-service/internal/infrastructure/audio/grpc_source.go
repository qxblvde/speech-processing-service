package audio

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"syscall"

	pb "github.com/DictAI/Microservices/contracts/audio"
	"github.com/DictAI/Microservices/contracts/audio/transport"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type SourceConfig struct {
	Endpoint, ServerName      string
	CAFile, CertFile, KeyFile string
}

type GRPCSource struct {
	conn   *grpc.ClientConn
	client pb.AudioIngestServiceClient
}

var _ application.AudioSource = (*GRPCSource)(nil)

func NewGRPCSource(c SourceConfig) (*GRPCSource, error) {
	t, err := transport.Load(c.CAFile, c.CertFile, c.KeyFile)
	if err != nil {
		return nil, err
	}
	return NewGRPCSourceTLS(c.Endpoint, c.ServerName, t)
}

func NewGRPCSourceTLS(endpoint, serverName string, t *tls.Config) (*GRPCSource, error) {
	if endpoint == "" {
		return nil, errors.New("audio endpoint required")
	}
	t, err := transport.Client(t, serverName)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(credentials.NewTLS(t)), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(128*1024)))
	if err != nil {
		return nil, err
	}
	return &GRPCSource{conn: conn, client: pb.NewAudioIngestServiceClient(conn)}, nil
}
func (s *GRPCSource) Close() error { return s.conn.Close() }

func (s *GRPCSource) Open(ctx context.Context, r application.AudioRequest) (io.ReadCloser, error) {
	if r.RecordingID == "" || r.OwnerUserID == "" {
		return nil, errors.New("audio and owner required")
	}
	workspace := ""
	if r.WorkspaceID != nil {
		workspace = *r.WorkspaceID
	}
	ctx, cancel := context.WithCancel(ctx)
	if t, ok := delegation.FromContext(ctx); ok {
		ctx = metadata.AppendToOutgoingContext(ctx, "dictai-delegation-version", "1", "dictai-grant-id", t.GrantID, "dictai-job-id", t.JobID, "dictai-processing-version", t.Version)
	}
	stream, err := s.client.GetAudio(ctx, &pb.GetAudioRequest{AudioId: r.RecordingID, UploaderUserId: r.OwnerUserID, WorkspaceId: workspace})
	if err != nil {
		cancel()
		return nil, err
	}
	h, err := stream.Header()
	if err != nil {
		cancel()
		return nil, authorizationError(err)
	}
	if v := h.Get("dictai-audio-source"); len(v) != 1 || v[0] != "v1" {
		// A trailers-only denial may have an empty Header and nil Header error.
		// Recv preserves its actual authorization status for the application.
		_, recvErr := stream.Recv()
		cancel()
		if recvErr != nil && recvErr != io.EOF {
			return nil, authorizationError(recvErr)
		}
		return nil, errors.New("protected audio source acknowledgement missing")
	}
	return &grpcReader{stream: stream, cancel: cancel, audio: r.RecordingID, workspace: workspace}, nil
}

// Read has a single consumer; Close may run concurrently to interrupt Recv.
// No producer goroutine, pipe or unbounded queue is used.
type grpcReader struct {
	stream           pb.AudioIngestService_GetAudioClient
	cancel           context.CancelFunc
	once             sync.Once
	audio, workspace string
	pending          []byte
}

func (r *grpcReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(r.pending) == 0 {
		chunk, err := r.stream.Recv()
		if err != nil {
			r.Close()
			return 0, authorizationError(err)
		}
		if chunk.GetAudioId() != r.audio || chunk.GetWorkspaceId() != r.workspace || len(chunk.GetContent()) == 0 || len(chunk.GetContent()) > 64*1024 {
			r.Close()
			return 0, errors.New("invalid audio stream chunk")
		}
		r.pending = chunk.GetContent()
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}
func (r *grpcReader) Close() error { r.once.Do(r.cancel); return nil }

// Preparation wires the real source port into the existing Normalizer. It has
// no engines, job scheduler or publication side effects.
type Preparation struct {
	Source     application.AudioSource
	Normalizer *Normalizer
}

func (p *Prepared) Audio() application.AudioInput { return p.Input }

func (p Preparation) PrepareAudio(ctx context.Context, r application.AudioRequest) (application.PreparedAudio, error) {
	prepared, err := p.Prepare(ctx, r)
	if err != nil {
		return nil, &application.StageError{Stage: application.StagePreparation, Retryable: retryPreparation(err), Cause: err}
	}
	return prepared, nil
}

func retryPreparation(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.Aborted:
		return true
	case codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition:
		return false
	}
	var network net.Error
	if errors.As(err, &network) && (network.Timeout() || network.Temporary()) {
		return true
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.EIO) || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EMFILE) || errors.Is(err, os.ErrDeadlineExceeded)
}

func (p Preparation) Prepare(ctx context.Context, r application.AudioRequest) (*Prepared, error) {
	if p.Source == nil || p.Normalizer == nil {
		return nil, errors.New("audio preparation is not configured")
	}
	stream, err := p.Source.Open(ctx, r)
	if err != nil {
		return nil, err
	}
	return p.Normalizer.Prepare(ctx, stream)
}
