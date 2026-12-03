// Wallet: owns balances. Money only moves here.

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/gin-gonic/gin"
	_ "github.com/lib/pq"

	"github.com/T490-hue/Payment-Saga/internal/auth"
)

var db *sql.DB

func main() {
	token := auth.MustToken()

	var err error
	db, err = sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(25)

	r := gin.New()
	r.Use(gin.Recovery())
	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })

	v1 := r.Group("/v1", auth.Internal(token))
	v1.GET("/accounts/:id", getAccount)
	v1.GET("/audit", audit)
	v1.POST("/reserve", reserve)
	v1.POST("/commit", commit)
	v1.POST("/release", release)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Fatal(r.Run(":" + port))
}

func serverError(c *gin.Context, err error) {
	log.Printf("%s %s: %v", c.Request.Method, c.Request.URL.Path, err)
	c.JSON(500, gin.H{"error": "internal error"})
}

func getAccount(c *gin.Context) {
	id := c.Param("id")
	var available, reserved int64
	err := db.QueryRowContext(c.Request.Context(),
		`SELECT available_cents, reserved_cents FROM accounts WHERE id=$1`, id).Scan(&available, &reserved)
	if errors.Is(err, sql.ErrNoRows) {
		c.JSON(404, gin.H{"error": "account not found"})
		return
	}
	if err != nil {
		serverError(c, err)
		return
	}
	c.JSON(200, gin.H{"id": id, "available_cents": available, "reserved_cents": reserved})
}

// audit returns a consistent snapshot used by scripts/verify-balances.sh.
// It lets the check detect LEAKED HOLDS, not just "total is unchanged":
//
//	reserved_cents must equal pending_reservations_cents, and once the system
//	is idle pending_reservations must be 0.
func audit(c *gin.Context) {
	ctx := c.Request.Context()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		serverError(c, err)
		return
	}
	defer tx.Rollback()

	var avail, resv, pendingAmt, pendingCnt int64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(available_cents),0), COALESCE(SUM(reserved_cents),0) FROM accounts`).Scan(&avail, &resv); err != nil {
		serverError(c, err)
		return
	}
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(amount),0), COUNT(*) FROM reservations WHERE status='pending'`).Scan(&pendingAmt, &pendingCnt); err != nil {
		serverError(c, err)
		return
	}
	c.JSON(200, gin.H{
		"available_cents":            avail,
		"reserved_cents":             resv,
		"total_cents":                avail + resv,
		"pending_reservations_cents": pendingAmt,
		"pending_reservations":       pendingCnt,
	})
}

func reserve(c *gin.Context) {
	var req struct {
		SagaID    string `json:"saga_id" binding:"required"`
		AccountID string `json:"account_id" binding:"required"`
		ToAccount string `json:"to_account" binding:"required"`
		Amount    int64  `json:"amount" binding:"required,gt=0"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	if req.AccountID == req.ToAccount {
		c.JSON(422, gin.H{"error": "accounts must differ"})
		return
	}
	ctx := c.Request.Context()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		serverError(c, err)
		return
	}
	defer tx.Rollback()

	// Lock BOTH accounts up front, in sorted id order (the same order commit
	// uses). Locking only the source here lets the foreign key on to_account_id
	// take the destination lock later, in the opposite order to commit, which
	// is what produced the deadlocks. It also makes the idempotency check below
	// race-free: a duplicate request waits here and then sees the committed hold.
	rows, err := tx.QueryContext(ctx,
		`SELECT id, available_cents FROM accounts WHERE id IN ($1,$2) ORDER BY id FOR UPDATE`,
		req.AccountID, req.ToAccount)
	if err != nil {
		serverError(c, err)
		return
	}
	balances := map[string]int64{}
	for rows.Next() {
		var id string
		var bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			rows.Close()
			serverError(c, err)
			return
		}
		balances[id] = bal
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		serverError(c, err)
		return
	}
	available, ok := balances[req.AccountID]
	if !ok {
		c.JSON(422, gin.H{"error": "account not found"})
		return
	}

	// Idempotent replay.
	var exAcc, exTo, exStatus string
	var exAmt int64
	err = tx.QueryRowContext(ctx,
		`SELECT account_id, to_account_id, amount, status FROM reservations WHERE saga_id=$1`, req.SagaID).
		Scan(&exAcc, &exTo, &exAmt, &exStatus)
	switch {
	case err == nil:
		if exAcc != req.AccountID || exTo != req.ToAccount || exAmt != req.Amount {
			c.JSON(409, gin.H{"error": "saga_id already used with different parameters"})
			return
		}
		c.JSON(200, gin.H{"saga_id": req.SagaID, "reserved": exAmt, "status": exStatus})
		return
	case !errors.Is(err, sql.ErrNoRows):
		serverError(c, err)
		return
	}

	// Destination must exist, otherwise commit would credit nobody and destroy money.
	if _, ok := balances[req.ToAccount]; !ok {
		c.JSON(422, gin.H{"error": "destination account not found"})
		return
	}
	if available < req.Amount {
		c.JSON(422, gin.H{"error": "insufficient funds"})
		return
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE accounts SET available_cents=available_cents-$1, reserved_cents=reserved_cents+$1 WHERE id=$2`,
		req.Amount, req.AccountID); err != nil {
		serverError(c, err)
		return
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO reservations (saga_id, account_id, to_account_id, amount) VALUES ($1,$2,$3,$4)`,
		req.SagaID, req.AccountID, req.ToAccount, req.Amount); err != nil {
		serverError(c, err)
		return
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO ledger_entries (saga_id, account_id, amount, entry_type) VALUES ($1,$2,$3,'hold')`,
		req.SagaID, req.AccountID, req.Amount); err != nil {
		serverError(c, err)
		return
	}
	if err := tx.Commit(); err != nil {
		serverError(c, err)
		return
	}
	c.JSON(201, gin.H{"saga_id": req.SagaID, "reserved": req.Amount, "status": "pending"})
}
// lockReservation loads the reservation and holds a row lock on it for the
// rest of the transaction. Without this lock, a concurrent commit and release
// for the same saga could both read "pending" and BOTH act: one would pay Bob
// and the other would refund Alice (money created from nothing).
func lockReservation(ctx context.Context, tx *sql.Tx, sagaID string) (from, to string, amount int64, status string, err error) {
	err = tx.QueryRowContext(ctx,
		`SELECT account_id, to_account_id, amount, status FROM reservations WHERE saga_id=$1 FOR UPDATE`, sagaID).
		Scan(&from, &to, &amount, &status)
	return
}

func mustAffectOne(res sql.Result, err error, what string) error {
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return fmt.Errorf("%s affected %d rows, expected 1", what, n)
	}
	return nil
}

func commit(c *gin.Context) {
	var req struct {
		SagaID string `json:"saga_id" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		serverError(c, err)
		return
	}
	defer tx.Rollback()

	from, to, amount, status, err := lockReservation(ctx, tx, req.SagaID)
	if errors.Is(err, sql.ErrNoRows) {
		c.JSON(404, gin.H{"error": "reservation not found"})
		return
	}
	if err != nil {
		serverError(c, err)
		return
	}
	switch status {
	case "committed":
		c.JSON(200, gin.H{"saga_id": req.SagaID, "status": "committed"})
		return
	case "released":
		c.JSON(409, gin.H{"error": "cannot commit a released reservation"})
		return
	}

	// Lock both accounts in a fixed (sorted) order. Two opposite transfers
	// (A->B and B->A) otherwise lock the rows in opposite orders and deadlock.
	rows, err := tx.QueryContext(ctx, `SELECT id FROM accounts WHERE id IN ($1,$2) ORDER BY id FOR UPDATE`, from, to)
	if err != nil {
		serverError(c, err)
		return
	}
	for rows.Next() {
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		serverError(c, err)
		return
	}

	steps := []struct {
		what string
		sql  string
		args []any
	}{
		{"debit reserved", `UPDATE accounts SET reserved_cents=reserved_cents-$1 WHERE id=$2`, []any{amount, from}},
		{"credit", `UPDATE accounts SET available_cents=available_cents+$1 WHERE id=$2`, []any{amount, to}},
		{"reservation", `UPDATE reservations SET status='committed' WHERE saga_id=$1`, []any{req.SagaID}},
	}
	for _, s := range steps {
		res, err := tx.ExecContext(ctx, s.sql, s.args...)
		if err := mustAffectOne(res, err, s.what); err != nil {
			serverError(c, err)
			return
		}
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO ledger_entries (saga_id, account_id, amount, entry_type) VALUES ($1,$2,$3,'commit_debit'),($1,$4,$3,'commit_credit')`,
		req.SagaID, from, amount, to); err != nil {
		serverError(c, err)
		return
	}
	if err := tx.Commit(); err != nil {
		serverError(c, err)
		return
	}
	c.JSON(200, gin.H{"saga_id": req.SagaID, "status": "committed"})
}

func release(c *gin.Context) {
	var req struct {
		SagaID string `json:"saga_id" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		serverError(c, err)
		return
	}
	defer tx.Rollback()

	from, _, amount, status, err := lockReservation(ctx, tx, req.SagaID)
	if errors.Is(err, sql.ErrNoRows) {
		c.JSON(404, gin.H{"error": "reservation not found"})
		return
	}
	if err != nil {
		serverError(c, err)
		return
	}
	switch status {
	case "committed":
		c.JSON(409, gin.H{"error": "cannot release a committed reservation"})
		return
	case "released":
		c.JSON(200, gin.H{"saga_id": req.SagaID, "status": "released"})
		return
	}

	res, err := tx.ExecContext(ctx,
		`UPDATE accounts SET available_cents=available_cents+$1, reserved_cents=reserved_cents-$1 WHERE id=$2`, amount, from)
	if err := mustAffectOne(res, err, "release"); err != nil {
		serverError(c, err)
		return
	}
	res, err = tx.ExecContext(ctx, `UPDATE reservations SET status='released' WHERE saga_id=$1`, req.SagaID)
	if err := mustAffectOne(res, err, "reservation"); err != nil {
		serverError(c, err)
		return
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO ledger_entries (saga_id, account_id, amount, entry_type) VALUES ($1,$2,$3,'release')`,
		req.SagaID, from, amount); err != nil {
		serverError(c, err)
		return
	}
	if err := tx.Commit(); err != nil {
		serverError(c, err)
		return
	}
	c.JSON(200, gin.H{"saga_id": req.SagaID, "status": "released"})
}
