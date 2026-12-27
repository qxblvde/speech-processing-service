package grpcserver

import (
	"context"
	"crypto/tls"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type sendsKey struct{}
type rpcSends struct{ sync.WaitGroup }

// NewTransportServer owns the transport and the lifetime of cancellable sends.
// grpc-go cancels the real stream when the handler returns (WriteStatus), then
// calls stats.End. Joining there avoids waiting for Send before transport cancel.
func NewTransportServer(config *tls.Config, options ...grpc.ServerOption) *grpc.Server {
	options = append(options, grpc.Creds(credentials.NewTLS(config)), grpc.StatsHandler(sendLifecycle{}))
	return grpc.NewServer(options...)
}

type sendLifecycle struct{}

func (sendLifecycle) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, sendsKey{}, new(rpcSends))
}
func (sendLifecycle) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if _, end := event.(*stats.End); end {
		ctx.Value(sendsKey{}).(*rpcSends).Wait()
	}
}
func (sendLifecycle) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (sendLifecycle) HandleConn(context.Context, stats.ConnStats)                       {}

func sendWithContext(ctx context.Context, streamCtx context.Context, send func() error) error {
	sends, ok := streamCtx.Value(sendsKey{}).(*rpcSends)
	if !ok {
		return status.Error(codes.Internal, "audio transport lifecycle is not configured")
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	done := make(chan error, 1)
	sends.Add(1)
	go func() {
		defer sends.Done()
		done <- send()
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Returning the handler closes the real RPC. stats.End joins this send;
		// it is never an unowned, indefinitely detached goroutine.
		return status.FromContextError(ctx.Err()).Err()
	}
}
