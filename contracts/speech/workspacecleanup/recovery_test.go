package workspacecleanup_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

type pausedJS struct {
	nats.JetStreamContext
	capture string
}

func (p pausedJS) PublishMsg(msg *nats.Msg, opts ...nats.PubOpt) (*nats.PubAck, error) {
	b, e := json.Marshal(struct {
		Subject string
		Data    []byte
		Header  nats.Header
	}{msg.Subject, msg.Data, msg.Header})
	if e != nil {
		return nil, e
	}
	if e = os.WriteFile(p.capture, b, 0600); e != nil {
		return nil, e
	}
	fmt.Println("PUBLISH_READY")
	time.Sleep(time.Minute)
	return nil, fmt.Errorf("parent must kill publisher")
}
func TestKilledPublisherHelper(t *testing.T) {
	if os.Getenv("DICTAI_DELETION_HELPER") != "publisher" {
		t.Skip("subprocess helper")
	}
	cfg, e := pgxpool.ParseConfig(os.Getenv("DICTAI_TEST_DATABASE_URL"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("DICTAI_DELETION_SCHEMA")
	cfg.ConnConfig.RuntimeParams["application_name"] = "task46-kill-publisher"
	db, e := pgxpool.NewWithConfig(context.Background(), cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	nc, e := nats.Connect(os.Getenv("DICTAI_DELETION_NATS"))
	if e != nil {
		t.Fatal(e)
	}
	defer nc.Close()
	js, _ := nc.JetStream()
	ctx := context.Background()
	release, e := workspacecleanup.Gate(ctx, db, ws)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	e = workspacecleanup.Publish(workspacecleanup.WithPublisher(ctx, db, "delete"), pausedJS{js, os.Getenv("DICTAI_DELETION_CAPTURE")}, "delayed-event", "events", []byte(`{"job_id":"delete"}`))
	t.Fatal(e)
}

func TestSIGKILLRecoveryAndDelayedBrokerRequest(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	nc := testsupport.Broker(t)
	js, _ := nc.JetStream()
	if _, e := js.AddStream(&nats.StreamConfig{Name: "DICTAI_SPEECH_EVENTS", Subjects: []string{"events"}}); e != nil {
		t.Fatal(e)
	}
	capture := filepath.Join(t.TempDir(), "publish.json")
	cmd := exec.Command(os.Args[0], "-test.run=^TestKilledPublisherHelper$", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), "DICTAI_DELETION_HELPER=publisher", "DICTAI_DELETION_SCHEMA="+db.Config().ConnConfig.RuntimeParams["search_path"], "DICTAI_DELETION_NATS="+nc.ConnectedUrl(), "DICTAI_DELETION_CAPTURE="+capture)
	out, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	cmd.Stderr = cmd.Stdout
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	ready := make(chan bool, 1)
	go func() {
		scan := bufio.NewScanner(out)
		for scan.Scan() {
			if strings.Contains(scan.Text(), "PUBLISH_READY") {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("publisher did not reach network boundary")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("publisher start timeout")
	}
	// A DB disconnect is NOT proof that the external process stopped.
	if _, e = db.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='task46-kill-publisher'`); e != nil {
		t.Fatal(e)
	}
	request(t, db)
	action := func(ctx context.Context, w string) error { return workspacecleanup.CleanBroker(ctx, db, js, w) }
	if e = workspacecleanup.Step(ctx, db, "broker", action); e != nil {
		t.Fatal(e)
	}
	var done bool
	db.QueryRow(ctx, `SELECT broker_done FROM workspace_deletions WHERE workspace_id=$1`, ws).Scan(&done)
	if done {
		t.Fatal("live disconnected process was reaped")
	}
	if e = cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	_ = cmd.Wait() // no callbacks/defers survive
	deadline := time.Now().Add(5 * time.Second)
	for !done && time.Now().Before(deadline) {
		db.Exec(ctx, `UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`)
		if e = workspacecleanup.Step(ctx, db, "broker", action); e != nil {
			t.Fatal(e)
		}
		db.QueryRow(ctx, `SELECT broker_done FROM workspace_deletions WHERE workspace_id=$1`, ws).Scan(&done)
		if !done {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !done {
		t.Fatal("restart could not reconcile killed actor")
	}
	var n int
	db.QueryRow(ctx, `SELECT count(*) FROM workspace_activities WHERE workspace_id=$1`, ws).Scan(&n)
	if n != 0 {
		t.Fatal("crashed activity remains")
	}
	db.QueryRow(ctx, `SELECT count(*) FROM workspace_publications WHERE workspace_id=$1`, ws).Scan(&n)
	if n != 0 {
		t.Fatal("crashed publication remains")
	}
	b, e := os.ReadFile(capture)
	if e != nil {
		t.Fatal(e)
	}
	var saved struct {
		Subject string
		Data    []byte
		Header  nats.Header
	}
	if e = json.Unmarshal(b, &saved); e != nil {
		t.Fatal(e)
	}
	if _, e = js.PublishMsg(&nats.Msg{Subject: saved.Subject, Data: saved.Data, Header: saved.Header}); e == nil {
		t.Fatal("delayed pre-crash request resurrected broker data")
	}
}

func TestBlockedWorkspaceDoesNotStarveAnother(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	release, e := workspacecleanup.Gate(ctx, db, ws)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	request(t, db)
	var done bool
	if e = db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, other, owner).Scan(&done); e != nil {
		t.Fatal(e)
	}
	calls := map[string]bool{}
	if e = workspacecleanup.Step(ctx, db, "files", func(_ context.Context, w string) error { calls[w] = true; return nil }); e != nil {
		t.Fatal(e)
	}
	if calls[ws] || !calls[other] {
		t.Fatal("busy workspace starved healthy workspace", calls)
	}
}

func TestInheritedChildHelper(t *testing.T) {
	if os.Getenv("DICTAI_DELETION_HELPER") != "inherited-child" {
		t.Skip("subprocess helper")
	}
	file := os.NewFile(3, "inherited-coordination-lock")
	if _, e := file.Stat(); e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	fmt.Println("CHILD_RUNNING")
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
		if _, e := os.Stat(os.Getenv("DICTAI_CHILD_RELEASE")); e == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
func TestParentWithInheritedChildHelper(t *testing.T) {
	if os.Getenv("DICTAI_DELETION_HELPER") != "inherited-parent" {
		t.Skip("subprocess helper")
	}
	cfg, e := pgxpool.ParseConfig(os.Getenv("DICTAI_TEST_DATABASE_URL"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("DICTAI_DELETION_SCHEMA")
	cfg.ConnConfig.RuntimeParams["application_name"] = "task46-inherited-parent"
	db, e := pgxpool.NewWithConfig(context.Background(), cfg)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	release, e := workspacecleanup.Gate(ctx, db, ws)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	cmd := exec.Command(os.Args[0], "-test.run=^TestInheritedChildHelper$", "-test.timeout=10s")
	cmd.Env = append(os.Environ(), "DICTAI_DELETION_HELPER=inherited-child")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	closeCopy, e := workspacecleanup.InheritIO(workspacecleanup.WithWorkspaceIO(ctx, db, ws), cmd)
	if e != nil {
		t.Fatal(e)
	}
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	closeCopy()
	time.Sleep(time.Minute)
}
func TestChildRetainsGateAfterParentSIGKILL(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "release-child")
	cmd := exec.Command(os.Args[0], "-test.run=^TestParentWithInheritedChildHelper$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "DICTAI_DELETION_HELPER=inherited-parent", "DICTAI_DELETION_SCHEMA="+db.Config().ConnConfig.RuntimeParams["search_path"], "DICTAI_CHILD_RELEASE="+path)
	pipe, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	cmd.Stderr = cmd.Stdout
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
		_ = os.WriteFile(path, []byte("release test child"), 0600)
	})
	ready := make(chan bool, 1)
	go func() {
		scan := bufio.NewScanner(pipe)
		for scan.Scan() {
			if strings.Contains(scan.Text(), "CHILD_RUNNING") {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("child not ready")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("child start timeout")
	}
	if _, e = db.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='task46-inherited-parent'`); e != nil {
		t.Fatal(e)
	}
	request(t, db)
	if e = cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	_ = cmd.Wait()
	called := false
	action := func(context.Context, string) error { called = true; return nil }
	if e = workspacecleanup.Step(ctx, db, "files", action); e != nil {
		t.Fatal(e)
	}
	if called {
		t.Fatal("cleanup ignored surviving child")
	}
	if e = os.WriteFile(path, []byte("release test child"), 0600); e != nil {
		t.Fatal(e)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !called && time.Now().Before(deadline) {
		db.Exec(ctx, `UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`)
		if e = workspacecleanup.Step(ctx, db, "files", action); e != nil {
			t.Fatal(e)
		}
		if !called {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !called {
		t.Fatal("cleanup did not resume after child exited")
	}
}

func TestFailedWorkspaceDoesNotStarveAnother(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	request(t, db)
	var done bool
	if e := db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, other, owner).Scan(&done); e != nil {
		t.Fatal(e)
	}
	calls := map[string]bool{}
	err := workspacecleanup.Step(ctx, db, "files", func(_ context.Context, w string) error {
		calls[w] = true
		if w == ws {
			return fmt.Errorf("injected failure")
		}
		return nil
	})
	if err == nil || !calls[ws] || !calls[other] {
		t.Fatal("failed workspace starved healthy workspace", calls, err)
	}
	if e := db.QueryRow(ctx, `SELECT files_done FROM workspace_deletions WHERE workspace_id=$1`, other).Scan(&done); e != nil || !done {
		t.Fatal("healthy intent not acknowledged", e)
	}
}
