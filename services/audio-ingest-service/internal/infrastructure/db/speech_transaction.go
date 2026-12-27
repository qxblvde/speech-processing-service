package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"audio-ingest-service/internal/application"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type SpeechTransactions struct{ DB *pgxpool.Pool }
type speechTransaction struct{ tx pgx.Tx }

var _ application.SpeechTransactionBoundary = (*SpeechTransactions)(nil)

func (b *SpeechTransactions) Within(ctx context.Context, work func(application.SpeechTransaction) error) error {
	if b.DB == nil || work == nil {
		return errors.New("speech transaction is not configured")
	}
	tx, err := b.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = work(speechTransaction{tx}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (t speechTransaction) Exec(ctx context.Context, query string, args ...any) error {
	_, err := t.tx.Exec(ctx, query, args...)
	return err
}
func (t speechTransaction) Enqueue(ctx context.Context, m application.DurableSpeechMessage) error {
	if m.EventID == "" || len(m.EventID) > 128 || m.JobID == "" || len(m.JobID) > 128 || len(m.Payload) == 0 || len(m.Payload) > 65536 || !json.Valid(m.Payload) {
		return errors.New("invalid speech outbox message")
	}
	// A transport-independent transaction boundary. The .16 producer owns typed
	// schema validation and authorization before calling this trusted port.
	h := sha256.Sum256(m.Payload)
	hash := hex.EncodeToString(h[:])
	_, err := t.tx.Exec(ctx, `INSERT INTO speech_outbox(event_id,job_id,subject,payload,payload_sha256)VALUES($1,$2,'speech.job.requested.v2',$3,$4)ON CONFLICT(event_id)DO NOTHING`, m.EventID, m.JobID, m.Payload, hash)
	if err != nil {
		return err
	}
	var old, job string
	if err = t.tx.QueryRow(ctx, `SELECT payload_sha256,job_id FROM speech_outbox WHERE event_id=$1`, m.EventID).Scan(&old, &job); err != nil {
		return err
	}
	if old != hash || job != m.JobID {
		return errors.New("speech outbox message conflicts")
	}
	return nil
}
