package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"io"
	"net/url"
	"strings"
	"unicode/utf8"

	"audio-ingest-service/internal/application"
	domainerrors "audio-ingest-service/internal/domain/errors"
	speech "github.com/DictAI/Microservices/contracts/speech"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type V2Uploads struct {
	DB                                      *pgxpool.Pool
	Storage                                 application.Storage
	Versions                                application.VersionedStorage
	Access                                  application.WorkspaceAccessChecker
	Callers                                 []string
	Version, EngineRevision, ConfigRevision string
	Fault                                   func(string) error
}
type requestJob struct {
	ID             string               `json:"job_id"`
	AudioID        string               `json:"audio_id"`
	Version        string               `json:"processing_version"`
	Access         speech.AccessContext `json:"access"`
	TraceID        string               `json:"trace_id"`
	CausationID    string               `json:"causation_id"`
	EngineRevision string               `json:"engine_revision"`
	ConfigRevision string               `json:"config_revision"`
	Options        struct {
		Language string `json:"language"`
		Mixed    bool   `json:"mixed"`
	} `json:"asr_options"`
}

func (r *V2Uploads) Submit(ctx context.Context, in application.V2UploadInput) (out application.V2UploadResult, err error) {
	if r.DB == nil || r.Storage == nil || len(r.Callers) == 0 {
		return out, errors.New("V2 upload unavailable")
	}
	ctx, releaseScratch, err := workspacecleanup.BeginUploadScratch(ctx, r.DB)
	if err != nil {
		return out, err
	}
	defer releaseScratch()
	scope, err := workspacecleanup.Scope(ctx, r.DB, in.WorkspaceID, in.OwnerID)
	if err != nil {
		return out, err
	}
	release, err := workspacecleanup.Gate(ctx, r.DB, scope)
	if err != nil {
		return out, err
	}
	defer release()
	for _, s := range []string{r.Version, r.EngineRevision, r.ConfigRevision} {
		if len(s) == 0 || len(s) > 128 || !utf8.ValidString(s) || strings.TrimSpace(s) != s || strings.ContainsAny(s, "\x00\r\n") {
			return out, errors.New("V2 upload revisions required")
		}
	}
	// Spool bounded encoded audio to disk; the PCM RIFF metadata is validated
	// against actual file/chunk sizes, never filename or browser Content-Type.
	f, err := workspacecleanup.CreateUploadFile(ctx, "spool")
	if err != nil {
		return out, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 32768)
	var size int64
	limited := io.LimitReader(in.File, (1<<30)+1)
	for {
		if err = ctx.Err(); err != nil {
			return out, err
		}
		n, e := limited.Read(buf)
		if n > 0 {
			if _, err = io.MultiWriter(f, h).Write(buf[:n]); err != nil {
				return out, err
			}
			size += int64(n)
		}
		if e == io.EOF {
			break
		}
		if e != nil {
			return out, e
		}
	}
	if size > 1<<30 {
		return out, invalidAudio("file_size_limit_exceeded")
	}
	if err = validateUploadWAV(f, size); err != nil {
		return out, err
	}
	// Include all processing inputs in the idempotency comparison.
	audioHash := hex.EncodeToString(h.Sum(nil))
	fingerprint, _ := json.Marshal([]any{audioHash, in.WorkspaceID, in.Anonymous, in.Language, in.Mixed, r.Version, r.EngineRevision, r.ConfigRevision})
	hash := speech.Digest(fingerprint)
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "upload:"+in.OwnerID+":"+in.IdempotencyKey); err != nil {
		return out, err
	}
	var previous string
	err = tx.QueryRow(ctx, `SELECT input_sha256,audio_id::text,session_id::text,job_id FROM speech_uploads WHERE owner_user_id=$1 AND idempotency_key=$2`, in.OwnerID, in.IdempotencyKey).Scan(&previous, &out.AudioID, &out.SessionID, &out.JobID)
	if err == nil {
		if previous != hash {
			return out, application.ErrUploadConflict
		}
		out.Version = r.Version
		out.StatusURL = statusURL(out.AudioID)
		return out, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	out.AudioID = uuid.NewString()
	out.JobID = uuid.NewString()
	out.Version = r.Version
	out.StatusURL = statusURL(out.AudioID)
	var workspace *string
	if !in.Anonymous {
		workspace = &in.WorkspaceID
	}
	key := in.WorkspaceID + "/" + out.AudioID + ".mp3"
	if in.Anonymous {
		key = "anonymous/" + out.AudioID + ".mp3"
		session := uuid.NewString()
		out.SessionID = &session
		if _, err = tx.Exec(ctx, `INSERT INTO anonymous_sessions(session_id,audio_id,owner_user_id,status)VALUES($1,$2,$3,'processing')`, session, out.AudioID, in.OwnerID); err != nil {
			return out, err
		}
	}
	j := requestJob{ID: out.JobID, AudioID: out.AudioID, Version: r.Version, Access: speech.AccessContext{OwnerUserID: in.OwnerID, WorkspaceID: workspace}, TraceID: out.JobID, CausationID: out.AudioID, EngineRevision: r.EngineRevision, ConfigRevision: r.ConfigRevision}
	j.Options.Language = in.Language
	j.Options.Mixed = in.Mixed
	request, _ := json.Marshal(j)
	dedup, _ := json.Marshal([]string{out.AudioID, in.OwnerID, r.Version})
	if _, err = tx.Exec(ctx, `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request)VALUES($1,$2,$3,$4,$5,$6)`, out.JobID, speech.Digest(dedup), out.AudioID, in.OwnerID, r.Version, request); err != nil {
		return out, err
	}
	callers, _ := json.Marshal(r.Callers)
	if _, err = tx.Exec(ctx, `INSERT INTO audio_read_grants(audio_id,owner_user_id,workspace_id,object_key,callers)VALUES($1,$2,$3,$4,$5)`, out.AudioID, in.OwnerID, workspace, key, callers); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO speech_uploads(owner_user_id,idempotency_key,input_sha256,workspace_id,audio_id,session_id,job_id)VALUES($1,$2,$3,$4,$5,$6,$7)`, in.OwnerID, in.IdempotencyKey, hash, workspace, out.AudioID, out.SessionID, out.JobID); err != nil {
		return out, err
	}
	eventID := speech.EventID(out.JobID, "request")
	payload, _ := json.Marshal(struct {
		Subject string     `json:"subject"`
		EventID string     `json:"event_id"`
		Job     requestJob `json:"job"`
	}{"speech.job.requested.v2", eventID, j})
	if err = (speechTransaction{tx}).Enqueue(ctx, application.DurableSpeechMessage{EventID: eventID, JobID: out.JobID, Payload: payload}); err != nil {
		return out, err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return out, err
	}
	installed, e := workspacecleanup.AccountScopesInstalled(ctx, r.DB)
	if e != nil {
		return out, e
	}
	if installed {
		if _, e = r.DB.Exec(ctx, `INSERT INTO account_upload_objects(audio_id,owner_user_id,object_key,workspace_id) VALUES($1,$2,$3,$4)`, out.AudioID, in.OwnerID, key, workspace); e != nil {
			return out, e
		}
	}
	if r.Versions != nil {
		if len(r.Callers) != 1 {
			return out, errors.New("one exact processing caller required")
		}
		version, e := r.Versions.PutVersion(ctx, key, f)
		if e != nil {
			return out, e
		}
		grantID, e := delegation.IssueTx(ctx, tx, delegation.Source{AudioID: out.AudioID, OwnerID: in.OwnerID, WorkspaceID: in.WorkspaceID, Key: key, Version: version, SHA256: audioHash, Size: size}, out.JobID, r.Version, r.Callers[0])
		if e != nil {
			return out, e
		}
		var envelope map[string]any
		if e = json.Unmarshal(payload, &envelope); e != nil {
			return out, e
		}
		envelope["delegation"] = delegation.Reference{GrantID: grantID, Version: "1"}
		payload, e = json.Marshal(envelope)
		if e != nil {
			return out, e
		}
		if _, e = tx.Exec(ctx, `UPDATE speech_outbox SET payload=$2,payload_sha256=$3 WHERE event_id=$1`, eventID, payload, speech.Digest(payload)); e != nil {
			return out, e
		}
	} else if err = r.Storage.Put(ctx, key, f); err != nil {
		return out, err
	}
	// Never delete the source on ambiguous commit: a committed job may exist.
	// A failed uncommitted upload can leave an unreferenced object for operator GC.
	if r.Fault != nil {
		if err = r.Fault("before_commit"); err != nil {
			return out, err
		}
	}
	err = tx.Commit(ctx)
	if err != nil {
		return out, err
	}
	if r.Fault != nil {
		err = r.Fault("after_commit")
	}
	return out, err
}

func (r *V2Uploads) Original(ctx context.Context, audio, owner string) (io.ReadCloser, error) {
	if _, err := uuid.Parse(audio); err != nil {
		return nil, pgx.ErrNoRows
	}
	var key string
	var workspace *string
	err := r.DB.QueryRow(ctx, `SELECT g.object_key,u.workspace_id FROM speech_uploads u
 JOIN audio_read_grants g ON g.audio_id=u.audio_id
 LEFT JOIN anonymous_sessions s ON s.session_id=u.session_id
 WHERE u.audio_id=$1 AND u.owner_user_id=$2 AND g.owner_user_id=$2 AND g.revoked_at IS NULL
 AND (u.session_id IS NULL OR (s.expires_at>clock_timestamp() AND s.status!='expired'))
 AND NOT EXISTS(SELECT 1 FROM speech_result_deletions d WHERE d.audio_id=u.audio_id::text AND d.owner_user_id=u.owner_user_id)`, audio, owner).Scan(&key, &workspace)
	if err != nil {
		return nil, err
	}
	if workspace != nil {
		release, e := workspacecleanup.Gate(ctx, r.DB, *workspace)
		if e != nil {
			return nil, pgx.ErrNoRows
		}
		if r.Access == nil {
			release()
			return nil, errors.New("workspace authorization unavailable")
		}
		allowed, e := r.Access.CanUpload(ctx, *workspace, owner)
		if e != nil || !allowed {
			release()
			return nil, pgx.ErrNoRows
		}
		var reader io.ReadCloser
		if r.Versions != nil {
			var version string
			e = r.DB.QueryRow(ctx, `SELECT version_id FROM audio_source_versions WHERE audio_id=$1 AND owner_user_id=$2 AND tombstoned_at IS NULL`, audio, owner).Scan(&version)
			if e == nil {
				reader, e = r.Versions.GetVersion(ctx, key, version)
			}
		} else {
			reader, e = r.Storage.Get(ctx, key)
		}
		if e != nil {
			release()
			return nil, e
		}
		return &workspaceReader{ReadCloser: reader, release: release}, nil
	}
	scope, e := workspacecleanup.Scope(ctx, r.DB, "", owner)
	if e != nil {
		return nil, e
	}
	release, e := workspacecleanup.Gate(ctx, r.DB, scope)
	if e != nil {
		return nil, e
	}
	var reader io.ReadCloser
	defer func() {
		if reader == nil {
			release()
		}
	}()
	if r.Versions != nil {
		var version string
		if err = r.DB.QueryRow(ctx, `SELECT version_id FROM audio_source_versions WHERE audio_id=$1 AND owner_user_id=$2 AND tombstoned_at IS NULL`, audio, owner).Scan(&version); err != nil {
			return nil, err
		}
		reader, err = r.Versions.GetVersion(ctx, key, version)
		if err != nil {
			return nil, err
		}
		return &workspaceReader{ReadCloser: reader, release: release}, nil
	}
	reader, err = r.Storage.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return &workspaceReader{ReadCloser: reader, release: release}, nil
}
func invalidAudio(reason string) error {
	return errors.Join(domainerrors.ErrInvalidInput, errors.New(reason))
}

type workspaceReader struct {
	io.ReadCloser
	release func()
}

func (r *workspaceReader) Close() error { err := r.ReadCloser.Close(); r.release(); return err }
func statusURL(audio string) string {
	return "/meetings/results/" + url.PathEscape(audio) + "/speech-status"
}
func (r *V2Uploads) Session(ctx context.Context, id, owner string) (map[string]any, error) {
	if _, err := uuid.Parse(id); err != nil {
		return nil, pgx.ErrNoRows
	}
	var audio, job, version, state string
	var expired bool
	err := r.DB.QueryRow(ctx, `SELECT u.audio_id::text,u.job_id,j.processing_version,j.state,s.expires_at<=clock_timestamp() FROM speech_uploads u JOIN anonymous_sessions s ON s.session_id=u.session_id JOIN speech_jobs j ON j.job_id=u.job_id WHERE u.session_id=$1 AND u.owner_user_id=$2`, id, owner).Scan(&audio, &job, &version, &state, &expired)
	if err != nil {
		return nil, err
	}
	if expired {
		state = "expired"
	} else if state == "completed" {
		state = "ready"
	}
	return map[string]any{"session_id": id, "audio_id": audio, "job_id": job, "processing_version": version, "status": state, "status_url": statusURL(audio), "confirm_required": false}, nil
}
