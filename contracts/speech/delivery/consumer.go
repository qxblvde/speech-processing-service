// Package delivery implements the shared V2 inbox/ack boundary for downstreams.
package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	speech "github.com/DictAI/Microservices/contracts/speech"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

type Consumer struct {
	DB                      *pgxpool.Pool
	Name, ArtifactDirectory string
	Save                    func(context.Context, pgx.Tx, speech.Ready, speech.Transcript) error
	// Fault is used by crash-boundary integration tests, never configured in runtime.
	Fault func(string) error
}

func (c *Consumer) hit(point string) error {
	if c.Fault != nil {
		return c.Fault(point)
	}
	return nil
}
func (c *Consumer) poison(ctx context.Context, b []byte, reason string) error {
	_, err := c.DB.Exec(ctx, `INSERT INTO speech_downstream_dead_letters(consumer,payload_sha256,reason)VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, c.Name, speech.Digest(b), reason)
	return err
}

// Accept returns terminal=true only after the inbox and projection commit (or
// a durable dead letter). Temporary missing artifacts remain unacknowledged.
func (c *Consumer) Accept(ctx context.Context, data []byte) (terminal bool, err error) {
	e, err := speech.DecodeReady(data)
	if err != nil {
		err = c.poison(ctx, data, "malformed")
		return err == nil, err
	}
	canonical, _ := json.Marshal(e)
	workspace := ""
	if e.Access.WorkspaceID != nil {
		workspace = *e.Access.WorkspaceID
	}
	scope, scopeErr := workspacecleanup.Scope(ctx, c.DB, workspace, e.Access.OwnerUserID)
	if scopeErr != nil {
		return false, scopeErr
	}
	if scope != "" {
		release, gateErr := workspacecleanup.Gate(ctx, c.DB, scope)
		if errors.Is(gateErr, workspacecleanup.ErrDeleted) {
			return true, nil
		}
		if gateErr != nil {
			return false, gateErr
		}
		defer release()
	}
	hash := speech.Digest(canonical)
	tx, err := c.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	// Serializes duplicate deliveries before loading the potentially large artifact.
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, c.Name+":"+e.JobID); err != nil {
		return false, err
	}
	var stored string
	err = tx.QueryRow(ctx, `SELECT payload_sha256 FROM speech_downstream_inbox WHERE consumer=$1 AND (event_id=$2 OR job_id=$3)`, c.Name, e.EventID, e.JobID).Scan(&stored)
	if err == nil {
		if stored != hash {
			tx.Rollback(ctx)
			err = c.poison(ctx, data, "conflict")
			return err == nil, err
		}
		return true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	// Compare against the authoritative committed producer event, not claimed IDs.
	var expected []byte
	err = tx.QueryRow(ctx, `SELECT payload FROM speech_outbox WHERE job_id=$1 AND subject=$2`, e.JobID, speech.ReadySubject).Scan(&expected)
	if err != nil {
		return false, err
	}
	original, err := speech.DecodeReady(expected)
	if err != nil {
		return false, err
	}
	want, _ := json.Marshal(original)
	if speech.Digest(want) != hash {
		tx.Rollback(ctx)
		err = c.poison(ctx, data, "conflict")
		return err == nil, err
	}
	_, t, err := speech.ReadArtifact(ctx, c.ArtifactDirectory, e.Result.Artifact)
	if err != nil {
		if errors.Is(err, speech.ErrInvalid) {
			tx.Rollback(ctx)
			err = c.poison(ctx, data, "artifact_invalid")
			return err == nil, err
		}
		return false, err
	}
	if err = e.Match(t); err != nil {
		tx.Rollback(ctx)
		err = c.poison(ctx, data, "conflict")
		return err == nil, err
	}
	if err = c.Save(ctx, tx, e, t); err != nil {
		return false, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO speech_downstream_inbox(consumer,event_id,payload_sha256,job_id)VALUES($1,$2,$3,$4)`, c.Name, e.EventID, hash, e.JobID); err != nil {
		return false, err
	}
	if err = c.hit("before_commit"); err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	if err = c.hit("after_commit"); err != nil {
		return false, err
	}
	return true, nil
}

func (c *Consumer) Run(ctx context.Context, nc *nats.Conn) error {
	if c.DB == nil || c.Save == nil || (c.Name != "summary" && c.Name != "results") {
		return speech.ErrInvalid
	}
	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	durable := "speech-" + c.Name + "-v2"
	cfg := nats.ConsumerConfig{Durable: durable, FilterSubject: speech.ReadySubject, AckPolicy: nats.AckExplicitPolicy, AckWait: 2 * time.Minute, MaxAckPending: 1, MaxDeliver: -1, MaxRequestBatch: 1}
	info, err := js.ConsumerInfo("DICTAI_SPEECH_EVENTS", durable)
	if errors.Is(err, nats.ErrConsumerNotFound) {
		_, err = js.AddConsumer("DICTAI_SPEECH_EVENTS", &cfg)
	} else if err == nil {
		x := info.Config
		if x.FilterSubject != cfg.FilterSubject || x.AckPolicy != cfg.AckPolicy || x.MaxDeliver != -1 || x.MaxAckPending != 1 || x.DeliverSubject != "" {
			return speech.ErrInvalid
		}
	}
	if err != nil {
		return err
	}
	sub, err := js.PullSubscribe(speech.ReadySubject, durable, nats.Bind("DICTAI_SPEECH_EVENTS", durable))
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	for ctx.Err() == nil {
		msgs, err := sub.Fetch(1, nats.MaxWait(time.Second))
		if errors.Is(err, nats.ErrTimeout) {
			continue
		}
		if err != nil {
			return err
		}
		work, cancel := context.WithTimeout(ctx, 90*time.Second)
		terminal, err := c.Accept(work, msgs[0].Data)
		if err == nil && terminal {
			err = msgs[0].AckSync(nats.Context(work))
		} else {
			_ = msgs[0].NakWithDelay(5 * time.Second)
		}
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return ctx.Err()
}
