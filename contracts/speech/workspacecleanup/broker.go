package workspacecleanup

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

// CleanBroker is run by the speech publisher under the exclusive IO gate.
// All publication paths hold a shared gate through PubAck and DB persistence.
// DeleteMsg removes individual sequences, never an entire shared stream.
func CleanBroker(ctx context.Context, db *pgxpool.Pool, js nats.JetStreamContext, workspace string) error {
	jobs := map[string]bool{}
	audio := map[string]bool{}
	for _, spec := range []struct {
		table, column string
		out           map[string]bool
	}{{"workspace_deleted_jobs", "job_id", jobs}, {"workspace_deleted_audio", "audio_id", audio}} {
		rows, err := db.Query(ctx, `SELECT `+spec.column+` FROM `+spec.table+` WHERE workspace_id=$1`, workspace)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			spec.out[id] = true
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	for _, stream := range []string{"DICTAI_SPEECH_JOBS", "DICTAI_SPEECH_EVENTS", "DICTAI_SPEECH_RESUMES", "DICTAI_SPEECH_SUMMARIES"} {
		info, err := js.StreamInfo(stream, nats.Context(ctx))
		if errors.Is(err, nats.ErrStreamNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if err = EnsureBarrier(ctx, js, stream); err != nil {
			return err
		}
		// PubAck orders all appends; delayed old-sequence requests are rejected.
		ack, e := js.Publish(BarrierSubject(stream), []byte(`{}`), nats.Context(ctx))
		if e != nil {
			return e
		}
		info, err = js.StreamInfo(stream, nats.Context(ctx))
		if err != nil {
			return err
		}
		for seq := info.State.FirstSeq; seq <= info.State.LastSeq && seq > 0; seq++ {
			if err = ctx.Err(); err != nil {
				return err
			}
			msg, e := js.GetMsg(stream, seq, nats.Context(ctx))
			if errors.Is(e, nats.ErrMsgNotFound) {
				continue
			}
			if e != nil {
				return e
			}
			if belongs(msg.Data, jobs, audio) {
				if e = js.DeleteMsg(stream, seq, nats.Context(ctx)); e != nil {
					return e
				}
			}
		}
		if err = js.DeleteMsg(stream, ack.Sequence, nats.Context(ctx)); err != nil && !errors.Is(err, nats.ErrMsgNotFound) {
			return err
		}
	}
	_, err := db.Exec(ctx, `DELETE FROM workspace_publications WHERE workspace_id=$1`, workspace)
	return err
}
func belongs(data []byte, jobs, audio map[string]bool) bool {
	var v struct {
		JobID       string `json:"job_id"`
		AudioID     string `json:"audio_id"`
		LegacyAudio string `json:"audioId"`
		Job         struct {
			ID    string `json:"job_id"`
			Audio string `json:"audio_id"`
		} `json:"job"`
	}
	if json.Unmarshal(data, &v) != nil {
		return false
	}
	return jobs[v.JobID] || jobs[v.Job.ID] || audio[v.AudioID] || audio[v.Job.Audio] || audio[v.LegacyAudio]
}
