// Orchestrator: drives each transfer through the saga state machine.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"

	"github.com/T490-hue/Payment-Saga/internal/mq"
	"github.com/T490-hue/Payment-Saga/internal/saga"
	"github.com/T490-hue/Payment-Saga/internal/store"
)

type app struct {
	db         *sql.DB
	cache      *store.Cache
	queue      mq.Publisher
	client     *http.Client
	walletURL  string
	riskURL    string
	token      string
	pauseAfter string      // demo hook: PAUSE_AFTER=reserved
	pauseUsed  atomic.Bool // pause only the first saga after start-up
	staleAfter time.Duration
}

func mustEnv(k string) string {
	v := os.Getenv(k)
	if v == "" {
		log.Fatalf("%s is required", k)
	}
	return v
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	db, err := sql.Open("postgres", mustEnv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(25)

	rdb := redis.NewClient(&redis.Options{
		Addr:         os.Getenv("REDIS_ADDR"),
		PoolSize:     20,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  300 * time.Millisecond,
		WriteTimeout: 300 * time.Millisecond,
	})

	stale, err := time.ParseDuration(envOr("RECOVERY_STALE_AFTER", "10s"))
	if err != nil {
		log.Fatalf("RECOVERY_STALE_AFTER: %v", err)
	}

	a := &app{
		db:         db,
		cache:      store.NewCache(rdb),
		queue:      mq.NewRabbitMQ(mustEnv("RABBITMQ_URL")),
		client:     &http.Client{Timeout: 5 * time.Second}, // never hang on a dead downstream
		walletURL:  mustEnv("WALLET_URL"),
		riskURL:    mustEnv("RISK_URL"),
		token:      mustEnv("INTERNAL_TOKEN"),
		pauseAfter: os.Getenv("PAUSE_AFTER"),
		staleAfter: stale,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go a.recoveryLoop(ctx)
	go a.relayLoop(ctx)

	r := gin.New()
	r.Use(gin.Recovery())
	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })
	r.POST("/v1/transfers", a.handleTransfer)
	r.GET("/v1/transfers", a.listTransfers)
	r.GET("/v1/transfers/:id", a.getTransfer)

	srv := &http.Server{Addr: ":" + envOr("PORT", "8080"), Handler: r}
	go func() {
		log.Printf("orchestrator listening on %s (idempotency_cache=%s)", srv.Addr, envOr("IDEMPOTENCY_CACHE", "redis"))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

// ---------------------------------------------------------------- HTTP layer

type transferReq struct {
	FromAccountID string `json:"from_account_id" binding:"required"`
	ToAccountID   string `json:"to_account_id" binding:"required"`
	AmountCents   int64  `json:"amount_cents" binding:"required,gt=0"`
	Currency      string `json:"currency" binding:"required,len=3"`
}

func (r transferReq) hash() string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d|%s", r.FromAccountID, r.ToAccountID, r.AmountCents, r.Currency)))
	return hex.EncodeToString(sum[:])
}

func (a *app) handleTransfer(c *gin.Context) {
	key := c.GetHeader("Idempotency-Key")
	if key == "" || len(key) > 200 {
		c.JSON(400, gin.H{"error": "Idempotency-Key header required (max 200 chars)"})
		return
	}
	var req transferReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	if req.FromAccountID == req.ToAccountID {
		c.JSON(400, gin.H{"error": "from and to accounts must differ"})
		return
	}
	hash := req.hash()
	ctx := c.Request.Context()

	// 1. Fast path: terminal results are immutable, so a Redis hit is always correct.
	if e, ok := a.cache.Get(ctx, key); ok {
		if e.RequestHash != hash {
			c.JSON(422, gin.H{"error": "Idempotency-Key was already used with a different request"})
			return
		}
		respond(c, e.Transfer, false)
		return
	}

	// 2. Atomically claim the key. The UNIQUE constraint makes this race-free:
	//    two concurrent requests with the same key cannot both insert.
	t := saga.Transfer{
		ID: uuid.NewString(), FromAccountID: req.FromAccountID, ToAccountID: req.ToAccountID,
		AmountCents: req.AmountCents, Currency: req.Currency,
		Status: saga.StatusStarted, IdempotencyKey: key,
	}
	inserted, err := a.insertSaga(ctx, t, hash)
	if err != nil {
		log.Printf("insertSaga: %v", err)
		c.JSON(500, gin.H{"error": "db error"})
		return
	}

	if !inserted { // duplicate key: return the saga's current state, never start a second one
		existing, existingHash, err := a.loadByKey(ctx, key)
		if err != nil {
			log.Printf("loadByKey: %v", err)
			c.JSON(500, gin.H{"error": "db error"})
			return
		}
		if existingHash != hash {
			c.JSON(422, gin.H{"error": "Idempotency-Key was already used with a different request"})
			return
		}
		a.cache.Put(ctx, key, store.Entry{RequestHash: hash, Transfer: existing})
		respond(c, existing, false)
		return
	}

	// 3. Run the saga detached from the client connection: if the client hangs
	//    up, the saga still finishes (or the recovery worker picks it up).
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 25*time.Second)
	defer cancel()
	a.advance(runCtx, t)

	final, err := a.loadSaga(ctx, t.ID)
	if err != nil {
		log.Printf("loadSaga: %v", err)
		c.JSON(500, gin.H{"error": "db error"})
		return
	}
	a.cache.Put(ctx, key, store.Entry{RequestHash: hash, Transfer: final})
	respond(c, final, true)
}

// respond maps saga status to an HTTP status code.
func respond(c *gin.Context, t saga.Transfer, created bool) {
	switch t.Status {
	case saga.StatusCommitted:
		if created {
			c.JSON(201, t)
		} else {
			c.JSON(200, t)
		}
	case saga.StatusCompensated, saga.StatusFailed:
		c.JSON(422, t)
	default: // still in flight: client retries with the same key
		c.JSON(202, t)
	}
}

func (a *app) listTransfers(c *gin.Context) {
	rows, err := a.db.QueryContext(c.Request.Context(), `SELECT `+sagaCols+` FROM sagas ORDER BY created_at DESC LIMIT 50`)
	if err != nil {
		c.JSON(500, gin.H{"error": "db error"})
		return
	}
	defer rows.Close()
	ts := []saga.Transfer{}
	for rows.Next() {
		t, err := scanTransfer(rows)
		if err != nil {
			c.JSON(500, gin.H{"error": "db error"})
			return
		}
		ts = append(ts, t)
	}
	if rows.Err() != nil {
		c.JSON(500, gin.H{"error": "db error"})
		return
	}
	c.JSON(200, ts)
}

func (a *app) getTransfer(c *gin.Context) {
	if _, err := uuid.Parse(c.Param("id")); err != nil { // avoid a Postgres uuid-syntax 500
		c.JSON(404, gin.H{"error": "transfer not found"})
		return
	}
	t, err := a.loadSaga(c.Request.Context(), c.Param("id"))
	if errors.Is(err, sql.ErrNoRows) {
		c.JSON(404, gin.H{"error": "transfer not found"})
		return
	}
	if err != nil {
		c.JSON(500, gin.H{"error": "db error"})
		return
	}
	c.JSON(200, t)
}


type outcome int

const (
	outOK        outcome = iota // downstream accepted
	outRejected                 // downstream definitively refused (do not retry)
	outTransient                // unknown result (timeout, 5xx): keep state, retry later
)

func (a *app) advance(ctx context.Context, t saga.Transfer) {
	for !saga.IsTerminal(t.Status) {
		var next saga.Transfer
		var ok bool

		switch t.Status {
		case saga.StatusStarted:
			out, err := a.callWallet(ctx, "reserve", t)
			switch out {
			case outOK:
				next, ok = a.setStatus(ctx, t, saga.StatusReserved)
			case outRejected: // e.g. insufficient funds: nothing was held
				log.Printf("saga %s: reserve rejected: %v", t.ID, err)
				next, ok = a.finish(ctx, t, saga.StatusFailed, "transfer.failed")
			default:
				log.Printf("saga %s: reserve inconclusive, will retry: %v", t.ID, err)
				return
			}

		case saga.StatusReserved:
			// Demo hook for scripts/demo-recovery.sh: stall once so the process can be killed.
			if a.pauseAfter == "reserved" && a.pauseUsed.CompareAndSwap(false, true) {
				log.Printf("PAUSE_AFTER=reserved: sleeping 30s for crash simulation")
				select {
				case <-time.After(30 * time.Second):
				case <-ctx.Done():
					return
				}
			}
			approved, err := a.callRisk(ctx, t)
			if err != nil { // hold stays in place; retried by recovery
				log.Printf("saga %s: risk inconclusive, will retry: %v", t.ID, err)
				return
			}
			if approved {
				next, ok = a.setStatus(ctx, t, saga.StatusRiskApproved)
			} else {
				next, ok = a.setStatus(ctx, t, saga.StatusCompensating)
			}

		case saga.StatusRiskApproved:
			// Once risk approved we only ever go forward. An inconclusive commit is
			// retried, never "compensated": the wallet may already have moved money.
			out, err := a.callWallet(ctx, "commit", t)
			switch out {
			case outOK:
				next, ok = a.finish(ctx, t, saga.StatusCommitted, "transfer.committed")
			case outRejected: // wallet says the hold is gone/released: unwind
				log.Printf("saga %s: commit rejected, compensating: %v", t.ID, err)
				next, ok = a.setStatus(ctx, t, saga.StatusCompensating)
			default:
				log.Printf("saga %s: commit inconclusive, will retry: %v", t.ID, err)
				return
			}

		case saga.StatusCompensating:
			out, err := a.callWallet(ctx, "release", t)
			switch out {
			case outOK:
				next, ok = a.finish(ctx, t, saga.StatusCompensated, "transfer.failed")
			case outRejected:
				log.Printf("saga %s: release rejected (needs manual review): %v", t.ID, err)
				next, ok = a.finish(ctx, t, saga.StatusFailed, "transfer.failed")
			default:
				log.Printf("saga %s: release inconclusive, will retry: %v", t.ID, err)
				return
			}
		}

		if !ok { // lost the compare-and-set race or DB error: someone else owns it now
			return
		}
		t = next
	}
}

// setStatus is a compare-and-set: it only succeeds if the row is still in t.Status.
func (a *app) setStatus(ctx context.Context, t saga.Transfer, to string) (saga.Transfer, bool) {
	res, err := a.db.ExecContext(ctx,
		`UPDATE sagas SET status=$1, updated_at=now() WHERE id=$2 AND status=$3`, to, t.ID, t.Status)
	if err != nil {
		log.Printf("saga %s: set %s->%s: %v", t.ID, t.Status, to, err)
		return t, false
	}
	if n, _ := res.RowsAffected(); n != 1 {
		log.Printf("saga %s: lost race moving %s->%s", t.ID, t.Status, to)
		return t, false
	}
	t.Status = to
	return t, true
}

// finish moves the saga to a terminal status AND writes the outbox event in
// ONE local Postgres transaction. Either both happen or neither does, so an
// event can never be lost between "committed" and "published".
func (a *app) finish(ctx context.Context, t saga.Transfer, to, event string) (saga.Transfer, bool) {
	next := t
	next.Status = to

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return t, false
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`UPDATE sagas SET status=$1, updated_at=now() WHERE id=$2 AND status=$3`, to, t.ID, t.Status)
	if err != nil {
		log.Printf("saga %s: finish: %v", t.ID, err)
		return t, false
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return t, false
	}
	body, _ := json.Marshal(next)
	if _, err := tx.ExecContext(ctx, `INSERT INTO outbox (event_type, payload) VALUES ($1,$2)`, event, string(body)); err != nil {
		log.Printf("saga %s: outbox insert: %v", t.ID, err)
		return t, false
	}
	if err := tx.Commit(); err != nil {
		log.Printf("saga %s: finish commit: %v", t.ID, err)
		return t, false
	}
	return next, true
}


func (a *app) callWallet(ctx context.Context, action string, t saga.Transfer) (outcome, error) {
	payload, _ := json.Marshal(map[string]any{
		"saga_id":    t.ID,
		"account_id": t.FromAccountID,
		"to_account": t.ToAccountID,
		"amount":     t.AmountCents,
	})
	url := fmt.Sprintf("%s/v1/%s", a.walletURL, action)

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(time.Duration(200<<attempt) * time.Millisecond):
			case <-ctx.Done():
				return outTransient, ctx.Err()
			}
		}
		// New request each attempt: a request body can only be read once.
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return outTransient, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Token", a.token)

		resp, err := a.client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		switch resp.StatusCode {
		case 200, 201:
			return outOK, nil
		case 400, 404, 409, 422:
			// A business rejection. Retrying cannot change the answer.
			return outRejected, fmt.Errorf("wallet %s returned %d", action, resp.StatusCode)
		default: // 5xx, 401, 429...: inconclusive
			lastErr = fmt.Errorf("wallet %s returned %d", action, resp.StatusCode)
		}
	}
	return outTransient, lastErr
}

func (a *app) callRisk(ctx context.Context, t saga.Transfer) (bool, error) {
	body, _ := json.Marshal(map[string]any{
		"saga_id":      t.ID,
		"amount":       t.AmountCents,
		"from_account": t.FromAccountID,
		"to_account":   t.ToAccountID,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.riskURL+"/v1/check", bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Token", a.token)

	resp, err := a.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 { // ANY non-200 is "unknown", never "declined"
		return false, fmt.Errorf("risk returned %d", resp.StatusCode)
	}
	var result struct {
		Approved bool `json:"approved"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return false, err
	}
	return result.Approved, nil
}

// ------------------------------------------------------------- persistence

const sagaCols = `id, from_account_id, to_account_id, amount_cents, currency, status, idempotency_key`

type scanner interface{ Scan(dest ...any) error }

func scanTransfer(s scanner, extra ...any) (saga.Transfer, error) {
	var t saga.Transfer
	dest := append([]any{&t.ID, &t.FromAccountID, &t.ToAccountID, &t.AmountCents, &t.Currency, &t.Status, &t.IdempotencyKey}, extra...)
	err := s.Scan(dest...)
	return t, err
}

func (a *app) insertSaga(ctx context.Context, t saga.Transfer, hash string) (bool, error) {
	res, err := a.db.ExecContext(ctx, `
		INSERT INTO sagas (id, from_account_id, to_account_id, amount_cents, currency, status, idempotency_key, request_hash)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (idempotency_key) DO NOTHING`,
		t.ID, t.FromAccountID, t.ToAccountID, t.AmountCents, t.Currency, t.Status, t.IdempotencyKey, hash)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (a *app) loadSaga(ctx context.Context, id string) (saga.Transfer, error) {
	return scanTransfer(a.db.QueryRowContext(ctx, `SELECT `+sagaCols+` FROM sagas WHERE id=$1`, id))
}

func (a *app) loadByKey(ctx context.Context, key string) (saga.Transfer, string, error) {
	var hash string
	t, err := scanTransfer(a.db.QueryRowContext(ctx,
		`SELECT `+sagaCols+`, request_hash FROM sagas WHERE idempotency_key=$1`, key), &hash)
	return t, hash, err
}

// ---------------------------------------------------------- crash recovery

// recoveryLoop repeatedly picks up sagas that are not terminal and have not
// been touched for staleAfter, then advances them. It runs at start-up AND
// continuously, so a downstream outage that outlives the original request is
// also healed, not just a process crash.
//
// The UPDATE ... FOR UPDATE SKIP LOCKED acts as a lease: it bumps updated_at,
// so other workers / replicas skip the row until the lease goes stale again.
func (a *app) recoveryLoop(ctx context.Context) {
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		a.recoverOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (a *app) recoverOnce(ctx context.Context) {
	rows, err := a.db.QueryContext(ctx, `
		UPDATE sagas SET updated_at = now()
		WHERE id IN (
			SELECT id FROM sagas
			WHERE status NOT IN ('committed','compensated','failed')
			  AND updated_at < now() - make_interval(secs => $1)
			ORDER BY updated_at
			LIMIT 20
			FOR UPDATE SKIP LOCKED)
		RETURNING `+sagaCols, a.staleAfter.Seconds())
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("recovery: query: %v", err)
		}
		return
	}
	var work []saga.Transfer
	for rows.Next() {
		t, err := scanTransfer(rows)
		if err != nil {
			log.Printf("recovery: scan: %v", err)
			continue
		}
		work = append(work, t)
	}
	rows.Close() // release the connection BEFORE making HTTP calls

	for _, t := range work {
		log.Printf("recovery: resuming saga %s from status=%s", t.ID, t.Status)
		runCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		a.advance(runCtx, t)
		cancel()
	}
}


func (a *app) relayLoop(ctx context.Context) {
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			a.flushOutbox(ctx)
		}
	}
}

func (a *app) flushOutbox(ctx context.Context) {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT id, event_type, payload FROM outbox WHERE NOT published ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return
	}
	type event struct {
		id      int64
		typ     string
		payload string
	}
	var evs []event
	for rows.Next() {
		var e event
		if err := rows.Scan(&e.id, &e.typ, &e.payload); err != nil {
			rows.Close()
			return
		}
		evs = append(evs, e)
	}
	rows.Close()
	if len(evs) == 0 {
		return
	}

	for _, e := range evs {
		pubCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := a.queue.Publish(pubCtx, e.typ, []byte(e.payload))
		cancel()
		if err != nil {
			log.Printf("outbox: publish %d (%s): %v - will retry", e.id, e.typ, err)
			break // keep ordering: stop at the first failure
		}
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET published=true WHERE id=$1`, e.id); err != nil {
			log.Printf("outbox: mark %d: %v", e.id, err)
			break
		}
	}
	if err := tx.Commit(); err != nil {
		log.Printf("outbox: commit: %v", err)
	}
}
