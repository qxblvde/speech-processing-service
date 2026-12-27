package activation

import (
	"context"
	"crypto/hmac"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/crypto/bcrypt"
)

type attempt struct {
	ID, Email, Key, State, Challenge      string
	User                                  sql.NullString
	Digest, RequestDigest, Start, Receipt []byte
	Expires                               time.Time
	Replay                                sql.NullTime
}

func seconds(until, now time.Time) int { return int(math.Max(0, math.Ceil(until.Sub(now).Seconds()))) }
func dbNow(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	var now time.Time
	err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return now, err
}
func validRequestKey(key string) bool {
	return len(key) >= 16 && len(key) <= 128 && strings.IndexFunc(key, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._:-", r))
	}) < 0
}
func (s *Store) loadAttempt(ctx context.Context, tx *sql.Tx, id string) (attempt, error) {
	var a attempt
	var user sql.NullString
	var email string
	err := tx.QueryRowContext(ctx, `SELECT user_id::text,email FROM email_registration_attempts WHERE registration_id=$1`, id).Scan(&user, &email)
	if errors.Is(err, sql.ErrNoRows) {
		return a, &Error{400, "registration_invalid", 0}
	}
	if err != nil {
		return a, err
	}
	// Same order as Register, including cover rows with no user_id: email
	// lifecycle -> account -> attempt -> email/reference quotas. This prevents
	// Resend(row -> quota) versus Register(quota -> row) deadlocks.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('activation-email:'||$1,0))`, email); err != nil {
		return a, err
	}
	if user.Valid {
		if err = lockAccount(ctx, tx, user.String); err != nil {
			return a, err
		}
	}
	err = tx.QueryRowContext(ctx, `SELECT registration_id,user_id::text,email,key_id,token_digest,request_digest,state,challenge_id,expires_at,start_response,confirmation_receipt,replay_until FROM email_registration_attempts WHERE registration_id=$1 FOR UPDATE`, id).Scan(&a.ID, &a.User, &a.Email, &a.Key, &a.Digest, &a.RequestDigest, &a.State, &a.Challenge, &a.Expires, &a.Start, &a.Receipt, &a.Replay)
	if errors.Is(err, sql.ErrNoRows) {
		return a, &Error{400, "registration_invalid", 0}
	}
	return a, err
}
func (s *Store) authorize(ctx context.Context, tx *sql.Tx, token string) (attempt, error) {
	id, err := tokenID(token)
	if err != nil {
		return attempt{}, err
	}
	a, err := s.loadAttempt(ctx, tx, id)
	if err != nil {
		return a, err
	}
	digest, err := s.Keys.tokenDigest(a.Key, a.Email, a.ID, token)
	if err != nil {
		return a, err
	}
	if !hmac.Equal(digest, a.Digest) {
		return attempt{}, &Error{400, "registration_invalid", 0}
	}
	return a, nil
}
func (s *Store) endAttempt(ctx context.Context, tx *sql.Tx, id, state string) error {
	var user sql.NullString
	err := tx.QueryRowContext(ctx, `UPDATE email_registration_attempts SET state=$2,start_response=NULL,confirmation_receipt=NULL,replay_until=NULL WHERE registration_id=$1 AND state='pending' RETURNING user_id::text`, id, state).Scan(&user)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_activation_outbox SET payload=NULL,state=CASE WHEN state IN('pending','sending') THEN 'suppressed' ELSE state END,reason=$2,finished_at=coalesce(finished_at,clock_timestamp()) WHERE challenge_id IN(SELECT challenge_id FROM email_activation_challenges WHERE registration_id=$1)`, id, state); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_activation_challenges SET current=false,state=CASE WHEN state='pending' THEN 'superseded' ELSE state END WHERE registration_id=$1`, id); err != nil {
		return err
	}
	if user.Valid {
		// Pending identities have no resource access. Invalidate their password as
		// well, without deleting FK-linked data or ever touching a verified account.
		_, err = tx.ExecContext(ctx, `UPDATE users SET password_hash='',display_name=NULL WHERE user_id=$1 AND email_verified_at IS NULL AND account_live(user_id::text) AND NOT EXISTS(SELECT 1 FROM email_registration_attempts WHERE user_id=$1 AND state='pending')`, user.String)
	}
	return err
}
func (s *Store) pending(ctx context.Context, tx *sql.Tx, a *attempt) error {
	if a.State != "pending" {
		status := 410
		if a.State == "completed" {
			status = 409
		}
		return &Error{status, "registration_" + a.State, 0}
	}
	now, err := dbNow(ctx, tx)
	if err != nil {
		return err
	}
	if !now.Before(a.Expires) {
		if err = s.endAttempt(ctx, tx, a.ID, "expired"); err != nil {
			return err
		}
		a.State = "expired"
		return &Error{410, "registration_expired", 0}
	}
	if a.User.Valid {
		var live bool
		if err = tx.QueryRowContext(ctx, `SELECT account_live($1) AND EXISTS(SELECT 1 FROM users WHERE user_id::text=$1 AND email_verified_at IS NULL)`, a.User.String).Scan(&live); err != nil {
			return err
		}
		if !live {
			return &Error{410, "registration_inactive", 0}
		}
	}
	return nil
}
func (s *Store) response(ctx context.Context, tx *sql.Tx, a attempt, token string) (Registration, error) {
	var codeExpires, now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT expires_at,clock_timestamp() FROM email_activation_challenges WHERE challenge_id=$1 AND registration_id=$2`, a.Challenge, a.ID).Scan(&codeExpires, &now); err != nil {
		return Registration{}, err
	}
	var cooldown sql.NullTime
	if err := tx.QueryRowContext(ctx, `SELECT max(expires_at) FROM email_activation_limits WHERE subject=$1`, opaqueSubject("cooldown-email", a.Email)).Scan(&cooldown); err != nil {
		return Registration{}, err
	}
	wait := 0
	if cooldown.Valid {
		wait = seconds(cooldown.Time, now)
	}
	return Registration{ID: a.Challenge, ExpiresIn: seconds(codeExpires, now), ResendAfter: wait, RegistrationID: a.ID, RegistrationToken: token, RegistrationExpiresAt: a.Expires, RegistrationExpiresIn: seconds(a.Expires, now)}, nil
}
func (s *Store) issueRegistration(ctx context.Context, tx *sql.Tx, a *attempt) error {
	cfg := s.config()
	id, err := randomID()
	if err != nil {
		return err
	}
	code, err := newCode()
	if err != nil {
		return err
	}
	user := a.User.String
	digest, err := s.Keys.digest(s.Keys.Active, user, a.Email, id, code)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_activation_outbox SET state='suppressed',payload=NULL,finished_at=clock_timestamp(),reason='superseded' WHERE challenge_id IN(SELECT challenge_id FROM email_activation_challenges WHERE registration_id=$1) AND state IN('pending','sending')`, a.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_activation_challenges SET current=false,state=CASE WHEN state='pending' THEN 'superseded' ELSE state END WHERE registration_id=$1`, a.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO email_activation_challenges(challenge_id,user_id,email,key_id,code_digest,expires_at,registration_id) VALUES($1,$2,$3,$4,$5,least($6::timestamptz,clock_timestamp()+make_interval(secs=>$7::integer)),$8)`, id, a.User, a.Email, s.Keys.Active, digest, a.Expires, cfg.CodeTTL, a.ID); err != nil {
		return err
	}
	if a.User.Valid {
		payload, e := s.Keys.Seal(s.Keys.Active, user, a.Email, id, code)
		if e != nil {
			return e
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO email_activation_outbox(challenge_id,payload) VALUES($1,$2)`, id, payload); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE email_registration_attempts SET challenge_id=$2 WHERE registration_id=$1`, a.ID, id)
	a.Challenge = id
	return err
}

// Register accepts raw password only in memory. Persisted credentials are bcrypt;
// request fingerprints and opaque capability checks are keyed HMACs.
func (s *Store) Register(ctx context.Context, email, password, requestKey, ip string, names ...string) (Registration, error) {
	name := ""
	if len(names) > 0 {
		name = strings.TrimSpace(names[0])
		if (names[0] != "" && name == "") || utf8.RuneCountInString(name) > 64 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return Registration{}, &Error{400, "invalid_request", 0}
		}
	}

	if err := s.ready(); err != nil {
		return Registration{}, err
	}
	normalized, err := NormalizeEmail(email)
	if err != nil {
		return Registration{}, err
	}
	email = normalized
	if len(password) < 8 || len(password) > 72 {
		return Registration{}, &Error{400, "invalid_password", 0}
	}
	if !validRequestKey(requestKey) {
		return Registration{}, &Error{400, "invalid_idempotency_key", 0}
	}
	cfg := s.config()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Registration{}, err
	}
	defer tx.Rollback()
	if err = quota(ctx, tx, "issue-ip", ip, cfg.IssueIPMax, cfg.IssueWindow); err != nil {
		return Registration{}, commitError(tx, err)
	}
	key := opaqueSubject("register-key", requestKey)
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, key); err != nil {
		return Registration{}, err
	}
	var previous string
	err = tx.QueryRowContext(ctx, `SELECT registration_id FROM email_registration_attempts WHERE request_key=$1`, key).Scan(&previous)
	if err == nil {
		a, e := s.loadAttempt(ctx, tx, previous)
		if e != nil {
			return Registration{}, e
		}
		expected, e := s.Keys.requestDigest(a.Key, email, password, name)
		if e != nil {
			return Registration{}, e
		}
		if !hmac.Equal(expected, a.RequestDigest) {
			return Registration{}, commitError(tx, &Error{409, "idempotency_conflict", 0})
		}
		if e = s.pending(ctx, tx, &a); e != nil {
			return Registration{}, commitPublic(tx, e)
		}
		// Old cover attempts for now-active verified accounts must not reopen
		// the OTP UI on an exact retry. Fingerprint and IP limit are checked above.
		if !a.User.Valid {
			var active bool
			if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE lower(btrim(email))=$1 AND account_access(user_id::text))`, a.Email).Scan(&active); e != nil {
				return Registration{}, e
			}
			if active {
				return Registration{}, commitError(tx, &Error{409, "email_already_exists", 0})
			}
		}
		token, e := s.Keys.Open(a.Key, "registration-start", a.Email, a.ID, a.Start)
		if e != nil {
			return Registration{}, e
		}
		out, e := s.response(ctx, tx, a, token)
		if e != nil {
			return Registration{}, e
		}
		return out, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Registration{}, err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('activation-email:'||$1,0))`, email); err != nil {
		return Registration{}, err
	}
	var user sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT user_id::text FROM users WHERE lower(btrim(email))=$1`, email).Scan(&user)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Registration{}, err
	}
	if user.Valid {
		if err = lockAccount(ctx, tx, user.String); err != nil {
			return Registration{}, err
		}
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('account-email:'||$1,0))`, email); err != nil {
		return Registration{}, err
	}
	// Every new attempt, including conflicts for verified emails, consumes
	// identical persistent issue/cooldown budgets. Replacement cannot reset them.
	if err = quota(ctx, tx, "issue-email", email, cfg.IssueEmailMax, cfg.IssueWindow); err != nil {
		return Registration{}, commitError(tx, err)
	}
	if err = quota(ctx, tx, "cooldown-email", email, 1, cfg.Cooldown); err != nil {
		var p *Error
		if errors.As(err, &p) {
			p.Code = "resend_cooldown"
		}
		return Registration{}, commitError(tx, err)
	}
	// The user-approved conflict intentionally reveals a live verified email.
	// Keep it after all persistent issue/cooldown quotas and before any
	// password processing, challenge/outbox writes or identity mutation.
	var unavailable, active bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE lower(btrim(email))=$1 AND (email_verified_at IS NOT NULL OR NOT account_live(user_id::text))) OR EXISTS(SELECT 1 FROM account_deletion_emails WHERE lower(btrim(email))=$1), EXISTS(SELECT 1 FROM users WHERE lower(btrim(email))=$1 AND account_access(user_id::text))`, email).Scan(&unavailable, &active); err != nil {
		return Registration{}, err
	}
	if active {
		return Registration{}, commitError(tx, &Error{409, "email_already_exists", 0})
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return Registration{}, err
	}
	// Preserve the existing pending-name recovery only for password-proven
	// unverified identities. Deleting identities retain the cover flow.
	effectiveName := name
	var storedName, storedHash sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT display_name,password_hash FROM users WHERE lower(btrim(email))=$1`, email).Scan(&storedName, &storedHash)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Registration{}, err
	}
	comparisonHash := hash
	eligible := user.Valid && storedHash.Valid && !unavailable && name == ""
	if eligible {
		if _, e := bcrypt.Cost([]byte(storedHash.String)); e == nil {
			comparisonHash = []byte(storedHash.String)
		} else {
			eligible = false
		}
	}
	matches := bcrypt.CompareHashAndPassword(comparisonHash, []byte(password)) == nil
	if eligible && matches && storedName.Valid {
		effectiveName = storedName.String
	}
	rows, err := tx.QueryContext(ctx, `SELECT registration_id FROM email_registration_attempts WHERE email=$1 AND state='pending' ORDER BY registration_id`, email)
	if err != nil {
		return Registration{}, err
	}
	var old []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return Registration{}, err
		}
		old = append(old, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return Registration{}, err
	}
	for _, id := range old {
		if err = s.endAttempt(ctx, tx, id, "superseded"); err != nil {
			return Registration{}, err
		}
	}
	if unavailable {
		user = sql.NullString{}
	} else if user.Valid {
		result, e := tx.ExecContext(ctx, `UPDATE users SET password_hash=$2,display_name=NULLIF($3,'') WHERE user_id=$1 AND email_verified_at IS NULL AND account_live(user_id::text)`, user.String, string(hash), effectiveName)
		if e != nil {
			return Registration{}, e
		}
		n, e := result.RowsAffected()
		if e != nil {
			return Registration{}, e
		}
		if n != 1 {
			return Registration{}, errors.New("pending user changed")
		}
	} else {
		if err = tx.QueryRowContext(ctx, `INSERT INTO users(email,password_hash,display_name) VALUES($1,$2,NULLIF($3,'')) RETURNING user_id::text`, email, string(hash), name).Scan(&user); err != nil {
			return Registration{}, err
		}
	}
	id, err := randomID()
	if err != nil {
		return Registration{}, err
	}
	token, err := newRegistrationToken(id)
	if err != nil {
		return Registration{}, err
	}
	digest, err := s.Keys.tokenDigest(s.Keys.Active, email, id, token)
	if err != nil {
		return Registration{}, err
	}
	fingerprint, err := s.Keys.requestDigest(s.Keys.Active, email, password, name)
	if err != nil {
		return Registration{}, err
	}
	start, err := s.Keys.Seal(s.Keys.Active, "registration-start", email, id, token)
	if err != nil {
		return Registration{}, err
	}
	a := attempt{ID: id, User: user, Email: email, Key: s.Keys.Active, State: "pending"}
	if err = tx.QueryRowContext(ctx, `INSERT INTO email_registration_attempts(registration_id,user_id,email,key_id,token_digest,request_key,request_digest,challenge_id,expires_at,start_response) VALUES($1,$2,$3,$4,$5,$6,$7,'',clock_timestamp()+make_interval(secs=>$8::integer),$9) RETURNING expires_at`, id, user, email, a.Key, digest, key, fingerprint, cfg.RegistrationTTL, start).Scan(&a.Expires); err != nil {
		return Registration{}, err
	}
	if err = s.issueRegistration(ctx, tx, &a); err != nil {
		return Registration{}, err
	}
	out, err := s.response(ctx, tx, a, token)
	if err != nil {
		return Registration{}, err
	}
	return out, tx.Commit()
}
func (s *Store) Resend(ctx context.Context, token, challenge, ip string) (Registration, error) {
	if err := s.ready(); err != nil {
		return Registration{}, err
	}
	cfg := s.config()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Registration{}, err
	}
	defer tx.Rollback()
	if err = quota(ctx, tx, "issue-ip", ip, cfg.IssueIPMax, cfg.IssueWindow); err != nil {
		return Registration{}, commitError(tx, err)
	}
	a, err := s.authorize(ctx, tx, token)
	if err != nil {
		return Registration{}, commitPublic(tx, err)
	}
	if err = s.pending(ctx, tx, &a); err != nil {
		return Registration{}, commitPublic(tx, err)
	}
	if challenge != a.Challenge {
		var old bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM email_activation_challenges WHERE registration_id=$1 AND challenge_id=$2)`, a.ID, challenge).Scan(&old); err != nil {
			return Registration{}, err
		}
		if !old {
			return Registration{}, commitError(tx, &Error{409, "challenge_conflict", 0})
		}
		// Lost-response retry: return the already rotated reference, no new email.
		out, e := s.response(ctx, tx, a, token)
		if e != nil {
			return Registration{}, e
		}
		return out, tx.Commit()
	}
	if err = quota(ctx, tx, "issue-email", a.Email, cfg.IssueEmailMax, cfg.IssueWindow); err != nil {
		return Registration{}, commitError(tx, err)
	}
	if err = quota(ctx, tx, "cooldown-email", a.Email, 1, cfg.Cooldown); err != nil {
		var p *Error
		if errors.As(err, &p) {
			p.Code = "resend_cooldown"
		}
		return Registration{}, commitError(tx, err)
	}
	if err = s.issueRegistration(ctx, tx, &a); err != nil {
		return Registration{}, err
	}
	out, err := s.response(ctx, tx, a, token)
	if err != nil {
		return Registration{}, err
	}
	return out, tx.Commit()
}

// commitPublic persists quotas/lifecycle transitions for expected API failures;
// infrastructure errors roll back rather than committing a partially changed flow.
func commitPublic(tx *sql.Tx, err error) error {
	var p *Error
	if errors.As(err, &p) {
		return commitError(tx, err)
	}
	return err
}
func (s *Store) Verify(ctx context.Context, token, challenge, code, ip string, mint Mint) (Verification, error) {
	if err := s.ready(); err != nil {
		return Verification{}, err
	}
	if len(challenge) != 32 || len(code) != 6 || strings.IndexFunc(code, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return Verification{}, &Error{400, "malformed_code", 0}
	}
	cfg := s.config()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Verification{}, err
	}
	defer tx.Rollback()
	if err = quota(ctx, tx, "verify-ip", ip, cfg.VerifyIPMax, cfg.VerifyIPWindow); err != nil {
		return Verification{}, commitError(tx, err)
	}
	a, err := s.authorize(ctx, tx, token)
	if err != nil {
		return Verification{}, commitPublic(tx, err)
	}
	// Completed attempts accept only exact successful challenge+code replay,
	// within a short recovery window, while the verified account is still live.
	if a.State == "completed" {
		failReplay := func() (Verification, error) {
			for _, b := range []struct {
				kind, value string
				max         int
			}{{"verify-email", a.Email, cfg.VerifyEmailMax}, {"verify-ref", a.Challenge, cfg.MaxAttempts}} {
				if e := quota(ctx, tx, b.kind, b.value, b.max, cfg.VerifyWindow); e != nil {
					var p *Error
					if errors.As(e, &p) {
						p.Code = "attempts_exhausted"
					}
					return Verification{}, commitPublic(tx, e)
				}
			}
			return Verification{}, commitError(tx, invalid())
		}

		now, e := dbNow(ctx, tx)
		if e != nil {
			return Verification{}, e
		}
		if !a.Replay.Valid || !now.Before(a.Replay.Time) || len(a.Receipt) == 0 {
			return Verification{}, commitError(tx, &Error{410, "confirmation_replay_expired", 0})
		}
		if challenge != a.Challenge {
			return failReplay()
		}
		var digest []byte
		var key string
		e = tx.QueryRowContext(ctx, `SELECT code_digest,key_id FROM email_activation_challenges WHERE registration_id=$1 AND challenge_id=$2 AND state='used'`, a.ID, challenge).Scan(&digest, &key)
		if e != nil {
			return Verification{}, e
		}
		expected, e := s.Keys.digest(key, a.User.String, a.Email, challenge, code)
		if e != nil {
			return Verification{}, e
		}
		if !hmac.Equal(digest, expected) {
			return failReplay()
		}
		var active bool
		if e = tx.QueryRowContext(ctx, `SELECT account_access($1)`, a.User.String).Scan(&active); e != nil {
			return Verification{}, e
		}
		if !a.User.Valid || !active {
			return Verification{}, commitError(tx, &Error{410, "registration_inactive", 0})
		}
		jwt, e := s.Keys.Open(a.Key, "registration-jwt", a.Email, a.ID, a.Receipt)
		if e != nil {
			return Verification{}, e
		}
		return Verification{"verified", jwt, "Bearer"}, tx.Commit()
	}
	if err = s.pending(ctx, tx, &a); err != nil {
		return Verification{}, commitPublic(tx, err)
	}
	for _, budget := range []struct {
		kind, value string
		max         int
	}{{"verify-email", a.Email, cfg.VerifyEmailMax}, {"verify-ref", challenge, cfg.MaxAttempts}} {
		if err = quota(ctx, tx, budget.kind, budget.value, budget.max, cfg.VerifyWindow); err != nil {
			var p *Error
			if errors.As(err, &p) {
				p.Code = "attempts_exhausted"
			}
			return Verification{}, commitError(tx, err)
		}
	}
	if challenge != a.Challenge {
		return Verification{}, commitError(tx, &Error{409, "challenge_superseded", 0})
	}
	var digest []byte
	var key string
	var expires, now time.Time
	var attempts int
	if err = tx.QueryRowContext(ctx, `SELECT code_digest,key_id,expires_at,attempts,clock_timestamp() FROM email_activation_challenges WHERE challenge_id=$1 AND registration_id=$2 AND current AND state='pending' FOR UPDATE`, challenge, a.ID).Scan(&digest, &key, &expires, &attempts, &now); err != nil {
		return Verification{}, err
	}
	if !now.Before(expires) {
		return Verification{}, commitError(tx, &Error{400, "code_expired", 0})
	}
	if attempts >= cfg.MaxAttempts {
		return Verification{}, commitError(tx, &Error{429, "attempts_exhausted", cfg.VerifyWindow})
	}
	expected, err := s.Keys.digest(key, a.User.String, a.Email, challenge, code)
	if err != nil {
		return Verification{}, err
	}
	if !hmac.Equal(digest, expected) || !a.User.Valid {
		if _, err = tx.ExecContext(ctx, `UPDATE email_activation_challenges SET attempts=attempts+1 WHERE challenge_id=$1`, challenge); err != nil {
			return Verification{}, err
		}
		return Verification{}, commitError(tx, invalid())
	}
	if mint == nil {
		return Verification{}, errors.New("JWT issuer unavailable")
	}
	jwt, err := mint(a.User.String, now)
	if err != nil {
		return Verification{}, err
	}
	encrypted, err := s.Keys.Seal(a.Key, "registration-jwt", a.Email, a.ID, jwt)
	if err != nil {
		return Verification{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE users SET email_verified_at=clock_timestamp() WHERE user_id=$1 AND email_verified_at IS NULL AND account_live(user_id::text) AND clock_timestamp()<$2 AND clock_timestamp()<$3`, a.User.String, a.Expires, expires)
	if err != nil {
		return Verification{}, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return Verification{}, err
	}
	if n != 1 {
		if e := s.pending(ctx, tx, &a); e != nil {
			return Verification{}, commitPublic(tx, e)
		}
		return Verification{}, commitError(tx, &Error{400, "code_expired", 0})
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_registration_attempts SET state='completed',confirmed_at=$2::timestamptz,replay_until=$2::timestamptz+make_interval(secs=>$3::integer),confirmation_receipt=$4,start_response=NULL WHERE registration_id=$1`, a.ID, now, cfg.ReplayTTL, encrypted); err != nil {
		return Verification{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_activation_challenges SET state='used' WHERE challenge_id=$1`, challenge); err != nil {
		return Verification{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE email_activation_outbox SET payload=NULL,state=CASE WHEN state IN('pending','sending') THEN 'suppressed' ELSE state END,finished_at=coalesce(finished_at,clock_timestamp()) WHERE challenge_id IN(SELECT challenge_id FROM email_activation_challenges WHERE registration_id=$1)`, a.ID); err != nil {
		return Verification{}, err
	}
	return Verification{"verified", jwt, "Bearer"}, tx.Commit()
}
func (s *Store) Cancel(ctx context.Context, token, ip string) error {
	if err := s.ready(); err != nil {
		return err
	}
	cfg := s.config()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = quota(ctx, tx, "cancel-ip", ip, cfg.VerifyIPMax, cfg.VerifyIPWindow); err != nil {
		return commitError(tx, err)
	}
	a, err := s.authorize(ctx, tx, token)
	if err != nil {
		return commitPublic(tx, err)
	}
	if a.State == "cancelled" {
		return tx.Commit()
	}
	if a.State == "completed" {
		return commitError(tx, &Error{409, "registration_completed", 0})
	}
	if err = s.pending(ctx, tx, &a); err != nil {
		return commitPublic(tx, err)
	}
	if err = s.endAttempt(ctx, tx, a.ID, "cancelled"); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) Cleanup(ctx context.Context) error {
	if err := s.ready(); err != nil {
		return err
	}
	cfg := s.config()
	rows, err := s.DB.QueryContext(ctx, `SELECT registration_id FROM email_registration_attempts WHERE state='pending' AND expires_at<=clock_timestamp() ORDER BY expires_at LIMIT 32`)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		tx, e := s.DB.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		a, e := s.loadAttempt(ctx, tx, id)
		if e == nil && a.State == "pending" {
			e = s.pending(ctx, tx, &a)
			var p *Error
			if errors.As(e, &p) && p.Code == "registration_expired" {
				e = nil
			}
		}
		if e != nil {
			tx.Rollback()
			var p *Error
			if errors.As(e, &p) && p.Code == "registration_invalid" {
				continue
			}
			return e
		}
		if e = tx.Commit(); e != nil {
			return e
		}
	}
	// Completed receipt is erased promptly; metadata retention supports safe
	// idempotency retries without extending capability or code lifetime.
	if _, err = s.DB.ExecContext(ctx, `UPDATE email_registration_attempts SET confirmation_receipt=NULL WHERE replay_until<=clock_timestamp() AND confirmation_receipt IS NOT NULL`); err != nil {
		return err
	}
	if _, err = s.DB.ExecContext(ctx, `DELETE FROM email_registration_attempts WHERE expires_at<clock_timestamp()-make_interval(secs=>$1::integer)`, cfg.Retention); err != nil {
		return err
	}
	_, err = s.DB.ExecContext(ctx, `UPDATE email_activation_outbox SET payload=NULL,state=CASE WHEN state='pending' THEN 'suppressed' ELSE state END WHERE challenge_id IN(SELECT challenge_id FROM email_activation_challenges WHERE expires_at<=clock_timestamp()) AND state<>'sending';
 DELETE FROM email_activation_challenges WHERE registration_id IS NULL AND created_at<clock_timestamp()-interval '24 hours';
 DELETE FROM email_activation_limits WHERE expires_at<clock_timestamp()-interval '1 hour'`)
	return err
}
func (s *Store) RunCleanup(ctx context.Context, onError func()) {
	tick := time.NewTicker(time.Duration(s.config().CleanupInterval) * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if err := s.Cleanup(ctx); err != nil && ctx.Err() == nil && onError != nil {
			onError()
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
