package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	shared "github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/minio/minio-go/v7"
)

// fileInventory models provider versions as real, isolated files. This tests
// crash/failure behavior without claiming an actual MinIO server was exercised.
type fileInventory struct {
	fakeMinIOClient
	objects map[string]string
	fail    bool
}

func (f *fileInventory) ListObjects(ctx context.Context, _ string, _ minio.ListObjectsOptions) <-chan minio.ObjectInfo {
	out := make(chan minio.ObjectInfo, len(f.objects))
	for id := range f.objects {
		key, version := splitVersion(id)
		out <- minio.ObjectInfo{Key: key, VersionID: version}
	}
	close(out)
	return out
}
func splitVersion(id string) (string, string) {
	for i := len(id) - 1; i >= 0; i-- {
		if id[i] == '|' {
			return id[:i], id[i+1:]
		}
	}
	return id, ""
}
func (f *fileInventory) RemoveObject(_ context.Context, _ string, key string, opts minio.RemoveObjectOptions) error {
	if f.fail {
		return errors.New("injected object deletion failure")
	}
	id := key + "|" + opts.VersionID
	if path, ok := f.objects[id]; ok {
		if e := os.Remove(path); e != nil {
			return e
		}
		delete(f.objects, id)
	}
	return nil
}
func TestWorkspaceCleanupFilesAndSQLWithInjectedFailure(t *testing.T) {
	db := shared.WorkspaceDatabase(t)
	ctx := context.Background()
	const w = "22222222-2222-4222-8222-222222222222"
	const keep = "33333333-3333-4333-8333-333333333333"
	const owner = "11111111-1111-4111-8111-111111111111"
	for _, sql := range []string{`INSERT INTO users(user_id,email,password_hash)VALUES('` + owner + `','owner@example.test','hash')`, `INSERT INTO workspaces(workspace_id,owner_user_id,name)VALUES('` + w + `','` + owner + `','delete'),('` + keep + `','` + owner + `','keep')`} {
		if _, e := db.Exec(ctx, sql); e != nil {
			t.Fatal(e)
		}
	}
	f := &fileInventory{objects: map[string]string{}, fail: true}
	dir := t.TempDir()
	ids := []string{w + "/a|v1", w + "/a|v2", w + "/a|null", keep + "/a|v1"}
	for i, id := range ids {
		path := filepath.Join(dir, string(rune('a'+i)))
		if e := os.WriteFile(path, []byte("fixture"), 0600); e != nil {
			t.Fatal(e)
		}
		f.objects[id] = path
	}
	store := &MinIOStorage{client: f, lister: f, bucket: "test"}
	var done bool
	if e := db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, w, owner).Scan(&done); e != nil {
		t.Fatal(e)
	}
	action := func(ctx context.Context, w string) error { return store.CleanWorkspace(ctx, db, w) }
	if e := workspacecleanup.Step(ctx, db, "audio", action); e == nil {
		t.Fatal("failure ignored")
	}
	if e := db.QueryRow(ctx, `SELECT audio_done FROM workspace_deletions WHERE workspace_id=$1`, w).Scan(&done); e != nil || done {
		t.Fatal("failure marked complete", e)
	}
	f.fail = false
	db.Exec(ctx, `UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`)
	if e := workspacecleanup.Step(ctx, db, "audio", action); e != nil {
		t.Fatal(e)
	}
	if len(f.objects) != 1 || f.objects[keep+"/a|v1"] == "" {
		t.Fatal("version cleanup crossed workspace boundary")
	}
	if e := store.CleanWorkspace(ctx, db, w); e != nil {
		t.Fatal("retry", e)
	}
}

func TestWorkspaceCleanupRejectsForeignLegacyKeysAndPrefixReferences(t *testing.T) {
	for _, scenario := range []string{"shared-legacy-key", "foreign-prefix"} {
		t.Run(scenario, func(t *testing.T) {
			db := shared.WorkspaceDatabase(t)
			ctx := context.Background()
			const w = "22222222-2222-4222-8222-222222222222"
			const keep = "33333333-3333-4333-8333-333333333333"
			const owner = "11111111-1111-4111-8111-111111111111"
			for _, q := range []string{`INSERT INTO users(user_id,email,password_hash)VALUES('` + owner + `','x@example.test','hash')`, `INSERT INTO workspaces(workspace_id,owner_user_id,name)VALUES('` + w + `','` + owner + `','delete'),('` + keep + `','` + owner + `','keep')`} {
				if _, e := db.Exec(ctx, q); e != nil {
					t.Fatal(e)
				}
			}
			key := "legacy/shared.pdf"
			if scenario == "foreign-prefix" {
				key = w + "/foreign.pdf"
			}
			if _, e := db.Exec(ctx, `INSERT INTO results(audio_id,workspace_id,upload_user_id,summary_key,transcript_key)VALUES('44444444-4444-4444-8444-444444444444',$1,$2,$3,'')`, keep, owner, key); e != nil {
				t.Fatal(e)
			}
			if scenario == "shared-legacy-key" {
				if _, e := db.Exec(ctx, `INSERT INTO results(audio_id,workspace_id,upload_user_id,summary_key,transcript_key)VALUES('55555555-5555-4555-8555-555555555555',$1,$2,'',$3)`, w, owner, key); e != nil {
					t.Fatal(e)
				}
			}
			path := filepath.Join(t.TempDir(), "document.pdf")
			if e := os.WriteFile(path, []byte("foreign document"), 0600); e != nil {
				t.Fatal(e)
			}
			f := &fileInventory{objects: map[string]string{key + "|v1": path}}
			store := &MinIOStorage{client: f, lister: f, bucket: "test"}
			var done bool
			if e := db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, w, owner).Scan(&done); e != nil {
				t.Fatal(e)
			}
			if e := workspacecleanup.Step(ctx, db, "audio", func(ctx context.Context, w string) error { return store.CleanWorkspace(ctx, db, w) }); e == nil {
				t.Fatal("foreign object was accepted")
			}
			b, e := os.ReadFile(path)
			if e != nil || string(b) != "foreign document" {
				t.Fatal("foreign bytes changed", e)
			}
			if e = db.QueryRow(ctx, `SELECT audio_done FROM workspace_deletions WHERE workspace_id=$1`, w).Scan(&done); e != nil || done {
				t.Fatal("conflict marked complete", e)
			}
		})
	}
}
