package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"audio-ingest-service/internal/application"
	infradb "audio-ingest-service/internal/infrastructure/db"
	"audio-ingest-service/internal/presentation/handler"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type crashSpoolReader struct {
	ctx   context.Context
	first bool
}

func (r *crashSpoolReader) Read(p []byte) (int, error) {
	if !r.first {
		r.first = true
		clear(p)
		return len(p), nil
	}
	fmt.Println("SPOOL_CRASH_READY")
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func TestWorkspaceAssemblyActor(t *testing.T) {
	mode := os.Getenv("DICTAI_WORKSPACE_ACTOR")
	if mode == "" {
		t.Skip("assembled integration actor")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, e := pgxpool.ParseConfig(os.Getenv("DICTAI_TEST_DATABASE_URL"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("DICTAI_ASSEMBLY_SCHEMA")
	cfg.MaxConns = 16
	cfg.ConnConfig.RuntimeParams["application_name"] = "assembled-audio-" + mode
	db, e := pgxpool.NewWithConfig(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	client, e := minio.New(os.Getenv("DICTAI_TEST_MINIO_ENDPOINT"), &minio.Options{Creds: credentials.NewStaticV4("task46-local", "task46-local-test-only", ""), Secure: false})
	if e != nil {
		t.Fatal(e)
	}
	bucket := os.Getenv("DICTAI_ASSEMBLY_BUCKET")
	exists, e := client.BucketExists(ctx, bucket)
	if e != nil {
		t.Fatal(e)
	}
	if !exists {
		if e = client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); e != nil {
			t.Fatal(e)
		}
		if e = client.SetBucketVersioning(ctx, bucket, minio.BucketVersioningConfiguration{Status: "Enabled"}); e != nil {
			t.Fatal(e)
		}
	}
	store, e := newMinIOStorageWithClient(ctx, client, bucket)
	if e != nil {
		t.Fatal(e)
	}
	if mode == "upload" || mode == "upload-crash" {
		h := &handler.V2UploadHandler{DB: db, Service: &application.V2UploadService{}}
		router := gin.New()
		router.POST("/upload", func(c *gin.Context) { c.Set("user_id", os.Getenv("DICTAI_ASSEMBLY_OWNER")); h.Upload(c) })
		server := httptest.NewServer(router)
		defer func() { stop(); server.Close() }()
		reader, writer := io.Pipe()
		multi := multipart.NewWriter(writer)
		go func() {
			if mode == "upload" {
				_ = multi.WriteField("workspace_id", os.Getenv("DICTAI_ASSEMBLY_WORKSPACE"))
			}
			part, err := multi.CreateFormFile("audio", "source.wav")
			if err == nil {
				if mode == "upload-crash" {
					_, _ = io.CopyN(part, bytes.NewReader(make([]byte, 40<<20)), 40<<20)
				} else {
					_, _ = part.Write(make([]byte, 1024))
				}
			}
			<-ctx.Done()
			_ = writer.CloseWithError(ctx.Err())
		}()
		request, e := http.NewRequestWithContext(ctx, "POST", server.URL+"/upload", reader)
		if e != nil {
			t.Fatal(e)
		}
		request.Header.Set("Content-Type", multi.FormDataContentType())
		response := make(chan struct{})
		go func() {
			defer close(response)
			resp, err := http.DefaultClient.Do(request)
			if err == nil {
				resp.Body.Close()
			}
		}()
		deadline := time.Now().Add(5 * time.Second)
		locked := false
		for !locked && time.Now().Before(deadline) {
			if e = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid WHERE a.application_name=$1 AND l.locktype='advisory' AND l.granted)`, "assembled-audio-"+mode).Scan(&locked); e != nil {
				t.Fatal(e)
			}
			if !locked {
				time.Sleep(20 * time.Millisecond)
			}
		}
		if !locked {
			t.Fatal("upload did not enter production form gate")
		}
		if mode == "upload-crash" {
			deadline = time.Now().Add(10 * time.Second)
			var staged int64
			for staged < 33<<20 && time.Now().Before(deadline) {
				staged = 0
				_ = filepath.WalkDir(os.Getenv("AUDIO_UPLOAD_SCRATCH_DIR"), func(path string, entry fs.DirEntry, err error) error {
					if err != nil {
						return err
					}
					if strings.HasPrefix(entry.Name(), "audio-") {
						info, e := entry.Info()
						if e == nil {
							staged += info.Size()
						}
					}
					return nil
				})
				if staged < 33<<20 {
					time.Sleep(20 * time.Millisecond)
				}
			}
			if staged < 33<<20 {
				t.Fatal("large multipart was not staged to disk", staged)
			}
			fmt.Println("MULTIPART_CRASH_READY")
			<-ctx.Done()
			<-response
			return
		}
		fmt.Println("UPLOAD_READY")
		<-ctx.Done()
		<-response
		return
	}
	if mode == "spool-crash" {
		repository := &infradb.V2Uploads{DB: db, Storage: store, Callers: []string{"spiffe://dictai.local/service/speech-processing-service"}, Version: "v1", EngineRevision: "fixture", ConfigRevision: "fixture"}
		_, e = repository.Submit(ctx, application.V2UploadInput{OwnerID: os.Getenv("DICTAI_ASSEMBLY_OWNER"), WorkspaceID: os.Getenv("DICTAI_ASSEMBLY_WORKSPACE"), IdempotencyKey: "crashed-spool", File: &crashSpoolReader{ctx: ctx}})
		t.Fatal("expected parent SIGKILL inside spool", e)
	}
	if mode == "cleanup" {
		go workspacecleanup.Run(ctx, db, "audio", func(ctx context.Context, w string) error { return store.CleanWorkspace(ctx, db, w) })
		fmt.Println("CLEANUP_READY")
		<-ctx.Done()
		return
	}
	w, job, owner := os.Getenv("DICTAI_ASSEMBLY_WORKSPACE"), os.Getenv("DICTAI_ASSEMBLY_JOB"), os.Getenv("DICTAI_ASSEMBLY_OWNER")
	key := w + "/" + job + ".mp3"
	var workspace *string
	if w != "" {
		workspace = &w
	} else {
		key = "anonymous/" + job + ".mp3"
	}
	if mode == "orphan" {
		if _, e = db.Exec(ctx, `INSERT INTO account_upload_objects(audio_id,owner_user_id,object_key)VALUES($1,$2,$3)`, job, owner, key); e != nil {
			t.Fatal(e)
		}
		for range 2 {
			if _, e = store.PutVersion(ctx, key, strings.NewReader("uncommitted upload fixture")); e != nil {
				t.Fatal(e)
			}
		}
		return
	}
	if mode == "prepare" {
		var version string
		for i := 0; i < 2; i++ {
			version, e = store.PutVersion(ctx, key, strings.NewReader("source fixture"))
			if e != nil {
				t.Fatal(e)
			}
		}
		digest := sha256.Sum256([]byte("source fixture"))
		if _, e = db.Exec(ctx, `INSERT INTO audio_read_grants(audio_id,owner_user_id,workspace_id,object_key,callers)VALUES($1,$2,$3,$4,'["spiffe://dictai.local/service/speech-processing-service"]')`, job, owner, workspace, key); e != nil {
			t.Fatal(e)
		}
		if _, e = db.Exec(ctx, `INSERT INTO audio_source_versions(audio_id,owner_user_id,workspace_id,object_key,version_id,sha256,byte_size)VALUES($1,$2,$3,$4,$5,$6,14)`, job, owner, workspace, key, version, hex.EncodeToString(digest[:])); e != nil {
			t.Fatal(e)
		}
		if w == "" {
			if _, e = db.Exec(ctx, `INSERT INTO anonymous_sessions(audio_id,owner_user_id)VALUES($1,$2)`, job, owner); e != nil {
				t.Fatal(e)
			}
			return
		}
		summary, transcript := w+"/"+job+"-summary.pdf", w+"/"+job+"-transcript.pdf"
		for _, k := range []string{summary, transcript} {
			if _, e = store.PutVersion(ctx, k, strings.NewReader("legacy PDF fixture")); e != nil {
				t.Fatal(e)
			}
		}
		if _, e = db.Exec(ctx, `INSERT INTO results(audio_id,workspace_id,upload_user_id,summary_key,transcript_key,status)VALUES($1,$2,$3,$4,$5,'done')`, job, w, owner, summary, transcript); e != nil {
			t.Fatal(e)
		}
		return
	}
	if mode == "drop" {
		for obj := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
			if obj.Err != nil {
				t.Fatal(obj.Err)
			}
			if e = client.RemoveObject(ctx, bucket, obj.Key, minio.RemoveObjectOptions{VersionID: obj.VersionID}); e != nil {
				t.Fatal(e)
			}
		}
		if e = client.RemoveBucket(ctx, bucket); e != nil {
			t.Fatal(e)
		}
		return
	}
	count := 0
	prefix := w + "/"
	if w == "" {
		prefix = "anonymous/" + job + ".mp3"
	}
	for obj := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true, WithVersions: true}) {
		if obj.Err != nil {
			t.Fatal(obj.Err)
		}
		count++
	}
	if mode == "missing" && count != 0 {
		t.Fatal("source/document versions remain", count)
	}
	if mode == "present" && count == 0 {
		t.Fatal("other workspace lost source versions")
	}
}
