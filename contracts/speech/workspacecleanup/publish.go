package workspacecleanup

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"strconv"
)

type publisherKey struct{}
type publisherScope struct {
	DB  *pgxpool.Pool
	Job string
}

func WithPublisher(ctx context.Context, db *pgxpool.Pool, job string) context.Context {
	return context.WithValue(ctx, publisherKey{}, publisherScope{db, job})
}

// Capture the stream sequence BEFORE registering publication intent. The SQL
// trigger rejects registration after a deletion tombstone. Thus every possible
// delayed request uses a sequence older than the cleanup barrier's PubAck.
// Never refresh/retry this sequence inside one call after a failed precondition.
func Publish(ctx context.Context, js nats.JetStreamContext, id, subject string, payload []byte) error {
	stream, e := js.StreamNameBySubject(subject, nats.Context(ctx))
	if e != nil {
		return e
	}
	info, e := js.StreamInfo(stream, nats.Context(ctx))
	if e != nil {
		return e
	}
	msg := nats.NewMsg(subject)
	msg.Data = payload
	msg.Header.Set(nats.MsgIdHdr, id)
	msg.Header.Set(nats.ExpectedStreamHdr, stream)
	msg.Header.Set(nats.ExpectedLastSeqHdr, strconv.FormatUint(info.State.LastSeq, 10))
	confirm := func() error { return nil }
	if scope, ok := ctx.Value(publisherKey{}).(publisherScope); ok {
		confirm, e = Publication(ctx, scope.DB, scope.Job, id)
		if e != nil {
			return e
		}
	}
	if _, e = js.PublishMsg(msg, nats.Context(ctx)); e != nil {
		return e
	}
	return confirm()
}

func BarrierSubject(stream string) string { return "speech.cleanup.barrier." + stream }
func BusinessSubjects(subjects []string, stream string) []string {
	var out []string
	for _, s := range subjects {
		if s != BarrierSubject(stream) {
			out = append(out, s)
		}
	}
	return out
}

// Only adds a private, unconsumed barrier subject. Business schema and consumer
// filters are unchanged. The cleanup principal receives only this extra grant.
func EnsureBarrier(ctx context.Context, js nats.JetStreamContext, stream string) error {
	info, e := js.StreamInfo(stream, nats.Context(ctx))
	if e != nil {
		return e
	}
	for _, s := range info.Config.Subjects {
		if s == BarrierSubject(stream) {
			return nil
		}
	}
	cfg := info.Config
	cfg.Subjects = append(cfg.Subjects, BarrierSubject(stream))
	_, e = js.UpdateStream(&cfg, nats.Context(ctx))
	return e
}
