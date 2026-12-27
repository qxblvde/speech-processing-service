package activation

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"math"
	"time"
)

type Store struct {
	DB     *sql.DB
	Keys   Keys
	Policy *Config
}
type Registration struct {
	ID                    string    `json:"challenge_id"`
	ExpiresIn             int       `json:"expires_in"`
	ResendAfter           int       `json:"resend_after"`
	RegistrationID        string    `json:"registration_id"`
	RegistrationToken     string    `json:"registration_token"`
	RegistrationExpiresAt time.Time `json:"registration_expires_at"`
	RegistrationExpiresIn int       `json:"registration_expires_in"`
}
type Challenge = Registration

type Verification struct {
	Status    string `json:"status"`
	Token     string `json:"token"`
	TokenType string `json:"token_type"`
}
type Mint func(string, time.Time) (string, error)

func opaqueSubject(kind, value string) string {
	h := sha256.Sum256([]byte(value))
	return kind + ":" + hex.EncodeToString(h[:])
}
func quota(ctx context.Context, tx *sql.Tx, kind, value string, max, seconds int) error {
	var hits int
	var remaining float64
	err := tx.QueryRowContext(ctx, `INSERT INTO email_activation_limits(subject,hits,expires_at) VALUES($1,1,clock_timestamp()+make_interval(secs=>$3::integer))
 ON CONFLICT(subject) DO UPDATE SET
 hits=CASE WHEN email_activation_limits.expires_at<=clock_timestamp() THEN 1 ELSE least(email_activation_limits.hits+1,$2+1) END,
 expires_at=CASE WHEN email_activation_limits.expires_at<=clock_timestamp() THEN clock_timestamp()+make_interval(secs=>$3::integer) ELSE email_activation_limits.expires_at END
 RETURNING hits,extract(epoch FROM expires_at-clock_timestamp())`, opaqueSubject(kind, value), max, seconds).Scan(&hits, &remaining)
	if err != nil {
		return err
	}
	if hits > max {
		return &Error{429, "rate_limited", int(math.Max(1, math.Ceil(remaining)))}
	}
	return nil
}
func commitError(tx *sql.Tx, err error) error {
	if e := tx.Commit(); e != nil {
		return e
	}
	return err
}
func lockAccount(ctx context.Context, tx *sql.Tx, id string) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('account-sql:'||$1,0))`, id); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('activation:'||$1,0))`, id)
	return err
}

func (s *Store) ready() error {
	if s == nil || s.DB == nil || len(s.Keys.Values[s.Keys.Active]) != 32 {
		return errors.New("activation unavailable")
	}
	return s.config().Validate()
}
