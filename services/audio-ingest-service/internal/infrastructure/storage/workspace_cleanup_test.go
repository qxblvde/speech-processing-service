package storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	shared "github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

func TestWorkspaceRealMinIOVersionsDatabaseDocumentsAndRetry(t *testing.T) {
	endpoint := os.Getenv("DICTAI_TEST_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("DICTAI_TEST_MINIO_ENDPOINT required for isolated MinIO")
	}
	db := shared.WorkspaceDatabase(t)
	ctx := context.Background()
	client, e := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4("task46-local", "task46-local-test-only", ""), Secure: false})
	if e != nil {
		t.Fatal(e)
	}
	bucket := "task46-" + time.Now().Format("20060102150405.000000000")
	bucket = strings.ReplaceAll(bucket, ".", "-")
	if e = client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		for obj := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
			if obj.Err == nil {
				_ = client.RemoveObject(ctx, bucket, obj.Key, minio.RemoveObjectOptions{VersionID: obj.VersionID})
			}
		}
		if e := client.RemoveBucket(ctx, bucket); e != nil {
			t.Error(e)
		}
	})
	if e = client.SetBucketVersioning(ctx, bucket, minio.BucketVersioningConfiguration{Status: "Enabled"}); e != nil {
		t.Fatal(e)
	}
	store, e := newMinIOStorageWithClient(ctx, client, bucket)
	if e != nil {
		t.Fatal(e)
	}
	const w = "22222222-2222-4222-8222-222222222222"
	const keep = "33333333-3333-4333-8333-333333333333"
	const owner = "11111111-1111-4111-8111-111111111111"
	const audio = "44444444-4444-4444-8444-444444444444"
	if _, e = db.Exec(ctx, `INSERT INTO users(user_id,email,password_hash)VALUES($1,'owner@example.test','hash')`, owner); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec(ctx, `INSERT INTO workspaces(workspace_id,owner_user_id,name)VALUES($1,$3,'delete'),($2,$3,'keep')`, w, keep, owner); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec(ctx, `INSERT INTO results(audio_id,workspace_id,upload_user_id,summary_key,transcript_key)VALUES($1,$2,$3,$4,$5)`, audio, w, owner, w+"/summary.pdf", w+"/transcript.pdf"); e != nil {
		t.Fatal(e)
	}
	keys := []string{w + "/source.wav", w + "/source.wav", w + "/summary.pdf", w + "/transcript.pdf", w + "/orphan.wav", keep + "/source.wav"}
	for _, key := range keys {
		if _, e = store.PutVersion(ctx, key, strings.NewReader("fixture")); e != nil {
			t.Fatal(e)
		}
	}
	if e = store.Delete(ctx, w+"/source.wav"); e != nil {
		t.Fatal(e)
	} // versioned delete marker
	var done bool
	if e = db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, w, owner).Scan(&done); e != nil {
		t.Fatal(e)
	}
	release, e := workspacecleanup.FormGate(ctx, db, false)
	if e != nil {
		t.Fatal(e)
	}
	action := func(ctx context.Context, w string) error { return store.CleanWorkspace(ctx, db, w) }
	if e = workspacecleanup.Step(ctx, db, "audio", action); e == nil {
		t.Fatal("active upload form not drained")
	}
	release()
	if _, e = db.Exec(ctx, `UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`); e != nil {
		t.Fatal(e)
	}
	if e = workspacecleanup.Step(ctx, db, "audio", action); e != nil {
		t.Fatal(e)
	}
	if e = store.CleanWorkspace(ctx, db, w); e != nil {
		t.Fatal("repeat cleanup", e)
	}
	var count int
	for obj := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
		if obj.Err != nil {
			t.Fatal(obj.Err)
		}
		count++
		if obj.Key != keep+"/source.wav" {
			t.Fatal("deleted version remains", obj.Key)
		}
	}
	if count != 1 {
		t.Fatal("other workspace changed", count)
	}
	for _, resource := range []string{"files", "broker", "summary"} {
		if e = workspacecleanup.Step(ctx, db, resource, func(context.Context, string) error { return nil }); e != nil {
			t.Fatal(e)
		}
	}
	if e = db.QueryRow(ctx, `SELECT count(*) FROM results WHERE workspace_id::text=$1`, w).Scan(&count); e != nil || count != 0 {
		t.Fatal("documents rows remain", e)
	}
	if e = db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, w, owner).Scan(&done); e != nil || !done {
		t.Fatal("repeat delete", e)
	}
}
