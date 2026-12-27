package activation

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
)

// A strict scripted driver proves the transaction exits on the conflict
// without executing challenge/outbox writes, account mutation or password-hash reads. The
// PostgreSQL integration tests separately verify the actual schema and SQL.
type conflictStep struct {
	sql string
	arg string
	row []driver.Value
}
type conflictDB struct {
	steps     []conflictStep
	committed bool
}

func (d *conflictDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *conflictDB) Driver() driver.Driver                        { return nil }
func (d *conflictDB) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (d *conflictDB) Close() error              { return nil }
func (d *conflictDB) Begin() (driver.Tx, error) { return d, nil }
func (d *conflictDB) Commit() error             { d.committed = true; return nil }
func (d *conflictDB) Rollback() error           { return nil }
func (d *conflictDB) consume(query string, args []driver.NamedValue) (conflictStep, error) {
	if len(d.steps) == 0 {
		return conflictStep{}, errors.New("unexpected SQL after conflict: " + query)
	}
	step := d.steps[0]
	d.steps = d.steps[1:]
	if !strings.Contains(query, step.sql) || (step.arg != "" && (len(args) == 0 || args[0].Value != step.arg)) {
		return conflictStep{}, errors.New("unexpected SQL or argument: " + query)
	}
	return step, nil
}
func (d *conflictDB) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	_, err := d.consume(query, args)
	return driver.RowsAffected(1), err
}
func (d *conflictDB) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	step, err := d.consume(query, args)
	if err != nil {
		return nil, err
	}
	return &conflictRows{row: step.row}, nil
}

type conflictRows struct{ row []driver.Value }

func (r *conflictRows) Columns() []string {
	if r.row == nil {
		return []string{"empty"}
	}
	return make([]string, len(r.row))
}
func (r *conflictRows) Close() error { return nil }
func (r *conflictRows) Next(dest []driver.Value) error {
	if r.row == nil {
		return io.EOF
	}
	copy(dest, r.row)
	r.row = nil
	return nil
}

func TestActiveRegistrationConflictTransaction(t *testing.T) {
	const email = "existing@example.test"
	const ip = "192.0.2.1"
	const key = "registration-test-key"
	for _, password := range []string{"password123", "different-password"} {
		t.Run(password, func(t *testing.T) {
			cfg := DefaultConfig()
			d := &conflictDB{steps: []conflictStep{
				{sql: "INSERT INTO email_activation_limits", arg: opaqueSubject("issue-ip", ip), row: []driver.Value{int64(1), float64(cfg.IssueWindow)}},
				{sql: "pg_advisory_xact_lock", arg: opaqueSubject("register-key", key)},
				{sql: "SELECT registration_id FROM email_registration_attempts", arg: opaqueSubject("register-key", key)},
				{sql: "'activation-email:'", arg: email},
				{sql: "SELECT user_id::text FROM users", arg: email, row: []driver.Value{"fixture-user"}},
				{sql: "'account-sql:'", arg: "fixture-user"},
				{sql: "'activation:'", arg: "fixture-user"},
				{sql: "'account-email:'", arg: email},
				{sql: "INSERT INTO email_activation_limits", arg: opaqueSubject("issue-email", email), row: []driver.Value{int64(1), float64(cfg.IssueWindow)}},
				{sql: "INSERT INTO email_activation_limits", arg: opaqueSubject("cooldown-email", email), row: []driver.Value{int64(1), float64(cfg.Cooldown)}},
				{sql: "account_access(user_id::text)", arg: email, row: []driver.Value{true, true}},
			}}
			db := sql.OpenDB(d)
			defer db.Close()
			store := &Store{DB: db, Keys: fixtureKeys(), Policy: &cfg}
			r, err := store.Register(context.Background(), email, password, key, ip)
			var conflict *Error
			if !errors.As(err, &conflict) || conflict.Status != 409 || conflict.Code != "email_already_exists" || r != (Registration{}) || !d.committed || len(d.steps) != 0 {
				t.Fatalf("want committed conflict without further SQL; got registration=%v error=%v committed=%v remaining=%d", r, err, d.committed, len(d.steps))
			}
		})
	}
}
