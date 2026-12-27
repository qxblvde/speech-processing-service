package grpcserver

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"audio-ingest-service/internal/application"
	pb "github.com/DictAI/Microservices/contracts/audio"
	"github.com/DictAI/Microservices/contracts/audio/transport"
	"github.com/DictAI/Microservices/contracts/audio/transport/testcerts"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type revocableGrant struct {
	testGrants
	revoked atomic.Bool
	failed  atomic.Bool
}

func (g *revocableGrant) Lookup(ctx context.Context, id string) (*application.AudioGrant, error) {
	if g.failed.Load() {
		return nil, io.ErrUnexpectedEOF
	}
	v, err := g.testGrants.Lookup(ctx, id)
	v.Revoked = g.revoked.Load()
	return v, err
}

type endlessSource struct {
	application.Storage
	reads  atomic.Int64
	closed chan struct{}
	once   sync.Once
}

func (s *endlessSource) Get(context.Context, string) (io.ReadCloser, error) { return s, nil }
func (s *endlessSource) Read(p []byte) (int, error) {
	s.reads.Add(1)
	clear(p)
	return len(p), nil
}
func (s *endlessSource) Close() error { s.once.Do(func() { close(s.closed) }); return nil }

// This observer joins after WriteStatus has canceled the real transport, before
// signalling completion to the test. It uses the same lifecycle as production.
type endingObserver struct {
	sendLifecycle
	ended chan error
}

func (o endingObserver) HandleRPC(ctx context.Context, s stats.RPCStats) {
	o.sendLifecycle.HandleRPC(ctx, s)
	if e, ok := s.(*stats.End); ok {
		o.ended <- e.Error
	}
}

func TestRevocationInterruptsFlowControlledSend(t *testing.T) {
	for _, failure := range []bool{false, true} {
		name := "tombstone"
		if failure {
			name = "dependency-error"
		}
		t.Run(name, func(t *testing.T) {
			pki := testcerts.New(t)
			serverTLS, err := transport.Server(pki.Server)
			require.NoError(t, err)
			ended := make(chan error, 1)
			// Use the production lifecycle with an end observer instead of a
			// second lifecycle so the observer's signal also proves sender join.
			server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)), grpc.StatsHandler(endingObserver{ended: ended}))
			store := &endlessSource{closed: make(chan struct{})}
			workspaceID := uuid.NewString()
			grants := &revocableGrant{testGrants: testGrants{workspace: workspaceID}}
			pb.RegisterAudioIngestServiceServer(server, NewAudioIngestServiceServer(store, &grpcTestAccessChecker{allowed: true}, unusedSessions{}, grants))
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(pki.Client(t, testcerts.Worker))), grpc.WithStaticStreamWindowSize(65535), grpc.WithStaticConnWindowSize(65535))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			// No deadline/client cancellation: the server must finish by itself.
			stream, err := pb.NewAudioIngestServiceClient(conn).GetAudio(context.Background(), &pb.GetAudioRequest{AudioId: uuid.NewString(), WorkspaceId: workspaceID, UploaderUserId: "user-1"})
			require.NoError(t, err)
			_, err = stream.Header()
			require.NoError(t, err)
			require.Eventually(t, func() bool { return store.reads.Load() >= 2 }, time.Second, time.Millisecond)
			// The infinite reader cannot reach EOF. With fixed 64 KiB receive
			// windows and no Recv, a stable read count proves send backpressure.
			n, stable := store.reads.Load(), time.Now()
			require.Eventually(t, func() bool {
				if next := store.reads.Load(); next != n {
					n, stable = next, time.Now()
				}
				return time.Since(stable) >= 200*time.Millisecond
			}, 2*time.Second, time.Millisecond, "source must be stalled in Send")
			started := time.Now()
			if failure {
				grants.failed.Store(true)
			} else {
				grants.revoked.Store(true)
			}
			select {
			case err := <-ended:
				want := codes.PermissionDenied
				if failure {
					want = codes.Unavailable
				}
				require.Equal(t, want, status.Code(err))
			case <-time.After(4 * time.Second):
				t.Fatal("RPC/sender did not terminate without client cancellation")
			}
			select {
			case <-store.closed:
			default:
				t.Fatal("source reader leaked")
			}
			t.Logf("blocked Send revoked and joined in %s; source reads=%d", time.Since(started), store.reads.Load())
			// Handler, reader and sender are already joined before client Recv.
			// Transport bytes queued before revocation may still be drained.
			for {
				_, recvErr := stream.Recv()
				if recvErr != nil {
					want := codes.PermissionDenied
					if failure {
						want = codes.Unavailable
					}
					require.Equal(t, want, status.Code(recvErr))
					break
				}
			}
			stopped := make(chan struct{})
			go func() { server.GracefulStop(); close(stopped) }()
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("server retains an RPC goroutine")
			}
		})
	}
}
