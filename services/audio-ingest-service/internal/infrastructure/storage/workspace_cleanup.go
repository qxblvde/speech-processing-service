package storage

import (
	"context"
	"errors"
	"strings"

	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
)

// CleanWorkspace removes every version and delete marker, including null
// versions and objects left by rolled-back uploads. Prefix ends at '/', so
// deleting workspace A cannot match workspace AB.
func (s *MinIOStorage) CleanWorkspace(ctx context.Context, db *pgxpool.Pool, w string) error {
	release, err := workspacecleanup.FormGate(ctx, db, true)
	if err != nil {
		return err
	}
	defer release()
	if err = workspacecleanup.CleanUploadScratch(ctx, db); err != nil {
		return err
	}
	// Freeze authoritative references while inspecting and deleting versions.
	// Writers take the shared counterpart in the database trigger.
	refs, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer refs.Rollback(ctx)
	var locked bool
	if err = refs.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('workspace-object-references',0))`).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("object references still changing")
	}
	if s.lister == nil {
		return errors.New("workspace inventory unavailable")
	}
	keys := map[string]bool{}
	rows, err := db.Query(ctx, `SELECT object_key FROM audio_read_grants WHERE workspace_id::text=$1 UNION SELECT object_key FROM audio_source_versions WHERE workspace_id=$1 UNION SELECT summary_key FROM results WHERE workspace_id::text=$1 UNION SELECT transcript_key FROM results WHERE workspace_id::text=$1`, w)
	if err != nil {
		return err
	}
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			rows.Close()
			return err
		}
		if key != "" {
			keys[key] = true
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	installed, e := workspacecleanup.AccountScopesInstalled(ctx, db)
	if e != nil {
		return e
	}
	if installed {
		rows, e := db.Query(ctx, `SELECT 'anonymous/'||audio_id||'.mp3' FROM workspace_deleted_audio WHERE workspace_id=$1 AND $1 LIKE 'account:%' UNION SELECT object_key FROM account_upload_objects WHERE audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=$1) UNION SELECT object_key FROM audio_read_grants WHERE audio_id::text IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=$1) UNION SELECT object_key FROM audio_source_versions WHERE audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=$1) UNION SELECT p.fragment_key FROM anonymous_speakers p JOIN anonymous_sessions s USING(session_id) WHERE s.audio_id::text IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=$1)`, w)
		if e != nil {
			return e
		}
		for rows.Next() {
			var key string
			if e = rows.Scan(&key); e != nil {
				rows.Close()
				return e
			}
			if key != "" {
				keys[key] = true
			}
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
	}
	// Every candidate, including prefix-only orphans, must be unshared. Legacy
	// document keys have no uniqueness constraint and are authoritative too.
	verifyOwner := func(key string) error {
		var conflict bool
		query := `SELECT EXISTS(SELECT 1 FROM audio_read_grants WHERE object_key=$1 AND workspace_id::text IS DISTINCT FROM $2) OR EXISTS(SELECT 1 FROM audio_source_versions WHERE object_key=$1 AND workspace_id IS DISTINCT FROM $2) OR EXISTS(SELECT 1 FROM results WHERE (summary_key=$1 OR transcript_key=$1) AND workspace_id::text IS DISTINCT FROM $2)`
		if installed {
			query = `SELECT EXISTS(SELECT 1 FROM audio_read_grants WHERE object_key=$1 AND cleanup_scope(workspace_id::text,owner_user_id) IS DISTINCT FROM $2) OR EXISTS(SELECT 1 FROM audio_source_versions WHERE object_key=$1 AND cleanup_scope(workspace_id,owner_user_id) IS DISTINCT FROM $2) OR EXISTS(SELECT 1 FROM results WHERE (summary_key=$1 OR transcript_key=$1) AND workspace_id::text IS DISTINCT FROM $2) OR EXISTS(SELECT 1 FROM account_upload_objects o WHERE object_key=$1 AND NOT EXISTS(SELECT 1 FROM workspace_deleted_audio a WHERE a.audio_id=o.audio_id AND a.workspace_id=$2)) OR EXISTS(SELECT 1 FROM anonymous_speakers p JOIN anonymous_sessions s USING(session_id) WHERE p.fragment_key=$1 AND cleanup_scope(NULL,s.owner_user_id::text) IS DISTINCT FROM $2)`
		}
		if err = db.QueryRow(ctx, query, key, w).Scan(&conflict); err != nil {
			return err
		}
		if conflict {
			return errors.New("object ownership conflict")
		}
		return nil
	}
	for key := range keys {
		if err = verifyOwner(key); err != nil {
			return err
		}
	}
	sweep := func(remove bool) error {
		for obj := range s.lister.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
			if obj.Err != nil {
				return obj.Err
			}
			if installed && strings.HasPrefix(w, "account:") && strings.HasPrefix(obj.Key, "anonymous/") {
				var known bool
				err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM account_upload_objects WHERE object_key=$1) OR EXISTS(SELECT 1 FROM audio_read_grants WHERE object_key=$1) OR EXISTS(SELECT 1 FROM audio_source_versions WHERE object_key=$1) OR EXISTS(SELECT 1 FROM anonymous_sessions WHERE 'anonymous/'||audio_id::text||'.mp3'=$1) OR EXISTS(SELECT 1 FROM anonymous_speakers WHERE fragment_key=$1)`, obj.Key).Scan(&known)
				if err != nil {
					return err
				}
				if !known {
					return errors.New("unattributed anonymous object blocks account deletion")
				}
			}
			if !strings.HasPrefix(obj.Key, w+"/") && !keys[obj.Key] {
				continue
			}
			if !remove {
				return errors.New("workspace objects remain")
			}
			if err := verifyOwner(obj.Key); err != nil {
				return err
			}
			if err := s.client.RemoveObject(ctx, s.bucket, obj.Key, minio.RemoveObjectOptions{VersionID: obj.VersionID}); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	if err = sweep(true); err != nil {
		return err
	}
	return sweep(false)
}
