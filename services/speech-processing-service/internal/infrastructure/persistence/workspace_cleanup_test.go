package persistence

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	shared "github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
)

func TestWorkspaceFilesBackfillUnknownCrashAndIsolation(t *testing.T) {
	db := shared.WorkspaceDatabase(t)
	ctx := context.Background()
	const w = "22222222-2222-4222-8222-222222222222"
	const owner = "11111111-1111-4111-8111-111111111111"
	const keep = "33333333-3333-4333-8333-333333333333"
	if _, e := db.Exec(ctx, `INSERT INTO users(user_id,email,password_hash)VALUES($1,'owner@example.test','hash')`, owner); e != nil {
		t.Fatal(e)
	}
	if _, e := db.Exec(ctx, `INSERT INTO workspaces(workspace_id,owner_user_id,name)VALUES($1,$3,'delete'),($2,$3,'keep')`, w, keep, owner); e != nil {
		t.Fatal(e)
	}
	for job, ws := range map[string]string{"target": w, "keep": keep} {
		if _, e := db.Exec(ctx, `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request)VALUES($1,$1,$1,$2,'v1',jsonb_build_object('access',jsonb_build_object('workspace_id',$3::text)))`, job, owner, ws); e != nil {
			t.Fatal(e)
		}
	}
	dir := t.TempDir()
	files, e := NewFileArtifacts(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer files.Close()
	files.DB = db
	target, e := files.PutJSON(ArtifactContext(ctx, "target"), "canonical:target", map[string]string{"text": "delete"})
	if e != nil {
		t.Fatal(e)
	}
	retained, e := files.PutJSON(ArtifactContext(ctx, "keep"), "canonical:keep", map[string]string{"text": "keep"})
	if e != nil {
		t.Fatal(e)
	}
	var done bool
	if e = db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, w, owner).Scan(&done); e != nil {
		t.Fatal(e)
	}
	if _, e = files.PutJSON(ArtifactContext(ctx, "target"), "late", map[string]string{"text": "late"}); e == nil {
		t.Fatal("late artifact write allowed")
	}
	unknown := filepath.Join(dir, ".pending-unattributed-old-file")
	if e = os.WriteFile(unknown, []byte("unknown"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = files.CleanWorkspace(ctx, db, w); e == nil {
		t.Fatal("unattributed file ignored")
	}
	// Explicit, test-owned resolution of historical ambiguity; no runtime GC.
	if e = os.Remove(unknown); e != nil {
		t.Fatal(e)
	}
	if e = workspacecleanup.Step(ctx, db, "files", func(ctx context.Context, w string) error { return files.CleanWorkspace(ctx, db, w) }); e != nil {
		t.Fatal(e)
	}
	name, _ := files.name(target)
	if _, e = os.Stat(filepath.Join(dir, name)); !os.IsNotExist(e) {
		t.Fatalf("target remains: %v", e)
	}
	name, _ = files.name(retained)
	if _, e = os.Stat(filepath.Join(dir, name)); e != nil {
		t.Fatal("other workspace lost", e)
	}
}
