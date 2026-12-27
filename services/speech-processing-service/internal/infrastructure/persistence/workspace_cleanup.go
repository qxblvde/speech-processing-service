package persistence

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/jackc/pgx/v5/pgxpool"
)

type artifactJobKey struct{}

func ArtifactContext(ctx context.Context, job string) context.Context {
	return context.WithValue(ctx, artifactJobKey{}, job)
}
func (f *FileArtifacts) register(ctx context.Context, name string) error {
	if f.DB == nil {
		return nil
	}
	installed, err := workspacecleanup.Installed(ctx, f.DB)
	if err != nil || !installed {
		return err
	}
	job, _ := ctx.Value(artifactJobKey{}).(string)
	if job == "" {
		return errors.New("artifact job provenance required")
	}
	scope, err := workspacecleanup.JobScope(ctx, f.DB, job)
	if err != nil {
		return err
	}
	if scope == "" {
		return nil
	}
	_, err = f.DB.Exec(ctx, `INSERT INTO workspace_artifacts(object_name,workspace_id,job_id) VALUES($1,$2,$3) ON CONFLICT(object_name) DO NOTHING`, name, scope, job)
	return err
}

// CleanWorkspace backfills historical deterministic keys from every stage,
// including running stages with no checkpoint reference. Unknown old pending
// UUID files cannot be attributed safely: fail closed, never delete another job.
func (f *FileArtifacts) CleanWorkspace(ctx context.Context, db *pgxpool.Pool, w string) error {
	known := map[string]string{}
	rows, err := db.Query(ctx, `SELECT j.job_id,COALESCE(j.request->'access'->>'workspace_id',''),COALESCE(s.stage,''),COALESCE(s.input_sha256,''),j.owner_user_id FROM speech_jobs j LEFT JOIN speech_job_stages s USING(job_id)`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var job, ws, stage, sha, owner string
		if err = rows.Scan(&job, &ws, &stage, &sha, &owner); err != nil {
			rows.Close()
			return err
		}
		ws, err = workspacecleanup.Scope(ctx, db, ws, owner)
		if err != nil {
			rows.Close()
			return err
		}
		known[objectName("canonical:"+job, ".json")] = ws
		if stage != "" {
			known[objectName("checkpoint:"+job+":"+stage+":"+sha, ".json")] = ws
			if stage == "prepare_audio" {
				known[objectName("source:"+job+":"+sha, ".audio")] = ws
			}
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = db.Query(ctx, `SELECT object_name,workspace_id FROM workspace_artifacts`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var n, ws string
		if err = rows.Scan(&n, &ws); err != nil {
			rows.Close()
			return err
		}
		if other, ok := known[n]; ok && other != ws {
			rows.Close()
			return errors.New("artifact ownership conflict")
		}
		known[n] = ws
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	// Read via the rooted directory, without following names outside the volume.
	dir, err := f.root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dir.ReadDir(-1)
	dir.Close()
	if err != nil {
		return err
	}
	var remove []string
	for _, entry := range entries {
		name := entry.Name()
		base := name
		if strings.HasPrefix(name, ".pending-") {
			rest := strings.TrimPrefix(name, ".pending-")
			if len(rest) < 70 {
				return errors.New("unattributed historical pending artifact")
			}
			if i := strings.Index(rest, ".json-"); i >= 0 {
				base = rest[:i+5]
			} else if i := strings.Index(rest, ".audio-"); i >= 0 {
				base = rest[:i+6]
			} else {
				return errors.New("unattributed historical pending artifact")
			}
		}
		ws, ok := known[base]
		if !ok || !safeObject.MatchString(base) || entry.Type()&os.ModeSymlink != 0 || entry.IsDir() {
			return errors.New("unattributed artifact blocks complete deletion")
		}
		if ws == w {
			remove = append(remove, name)
		}
	}
	for _, name := range remove {
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = f.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if f.CleanupFault != nil {
			if err = f.CleanupFault(); err != nil {
				return err
			}
		}
	}
	dir, err = f.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
